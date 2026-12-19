import json
import pytest
from fastapi.testclient import TestClient
from jsonschema import Draft202012Validator
from profile_os.api import create_app
from profile_os.bridge import ToolBridge, ToolBridgeError
from profile_os.mcp_server import MCPToolRunner, CloseoutCodeState, MCP_TOOLS
from profile_os.tool_schemas import START_SESSION


@pytest.fixture
def env(tmp_path):
    identity=tmp_path/'identity.md'
    identity.write_text('OWNER_PRIVATE_CANARY')
    app=create_app(data_dir=str(tmp_path/'data'),identity_file=str(identity))
    app.state.store.remember('tara', {'kind':'note','content':'MEMORY_PRIVATE_CANARY','tags':[]})
    with TestClient(app) as client:
        bridge=ToolBridge(client=client)
        runner=MCPToolRunner(bridge,closeout_signing_key='test',
            closeout_code_state=CloseoutCodeState(str(tmp_path/'closeout.db')))
        yield app,client,bridge,runner


def check(packet):
    Draft202012Validator(START_SESSION).validate(packet)


def test_legacy_packets_unchanged(env):
    app,c,b,r=env
    for args in [{'profile_id':'tara'},{'profile_id':'tara','mode':'conversation'}]:
        p=r.call('summon_companion',args)
        check(p)
        assert 'hydration' not in p and 'invocation' not in p
        assert p['identity']=='OWNER_PRIVATE_CANARY'
        assert p['memories'][0]['content']=='MEMORY_PRIVATE_CANARY'
    forum=r.call('summon_companion',{'profile_id':'tara','mode':'forum'})
    check(forum)
    assert forum['identity'] is None
    assert 'recent_session_log' not in forum
    assert 'thread_continuity' in forum


@pytest.mark.parametrize('mode',['editor','actor'])
def test_modes_keep_voice_avoid_private_autobiography_and_no_side_effects(env,mode,monkeypatch):
    app,c,b,r=env
    # Focused invocations must not even load private episodic context.
    def forbidden(*a,**k): raise AssertionError('private context loaded')
    monkeypatch.setattr(app.state.store,'boot',forbidden)
    monkeypatch.setattr(app.state.store,'recent_exchanges',forbidden)
    monkeypatch.setattr(app.state.store,'recent_session_log',forbidden)
    p=r.call('summon_companion',{'profile_id':'tara','mode':mode,'task':{'brief':'task only'}})
    check(p)
    assert p['who_you_are']==app.state.store._prompt_sections('tara')['who_you_are']
    assert p['voice']==app.state.store._prompt_sections('tara')['voice']
    assert p['what_you_do']
    assert 'OWNER_PRIVATE_CANARY' not in json.dumps(p)
    assert 'MEMORY_PRIVATE_CANARY' not in json.dumps(p)
    assert not {'memories','compact_state','recent_exchanges','recent_session_log','companion_directory','data_sources'} & p.keys()
    assert p['invocation']['mode']==mode
    assert p['invocation']['task']['brief']=='task only'
    assert p['hydration']['receipt']['retention_verified'] is False
    assert app.state.store.search('tara','task only')==[]


def test_delta_uses_declaration_no_receipt_and_reload(env):
    app,c,b,r=env
    p=r.call('summon_companion',{'profile_id':'tara','mode':'secondary',
        'session':{'id':'host','available_sections':['identity','system_contracts','companion_directory']}})
    check(p)
    assert p['invocation']['mode']=='conversation'
    assert p['hydration']['effective']=='delta'
    assert not {'identity','system_contracts','companion_directory'} & p.keys()
    assert p['who_you_are'] and p['what_you_do']
    assert p['voice']==app.state.store._prompt_sections('tara')['voice']
    assert p['hydration']['warnings']
    full=r.call('summon_companion',p['hydration']['reload'])
    check(full)
    assert full['hydration']['effective']=='full'
    assert full['identity']=='OWNER_PRIVATE_CANARY'
    assert 'system_contracts' in full
    for args in [{'profile_id':'tara','hydration':'delta'},
                 {'profile_id':'tara','hydration':'delta','session':{'context_reset':True,'available_sections':['identity']}}]:
        p=r.call('summon_companion',args)
        assert p['hydration']['fallback_to_full']
        assert p['identity']=='OWNER_PRIVATE_CANARY'


def test_editor_actor_workbench_and_unresolved_references(env):
    app,c,b,r=env
    editor=r.call('summon_companion',{'profile_id':'tara','mode':'editor'})
    assert 'not votes' in editor['invocation']['instructions']
    actor=r.call('summon_companion',{'profile_id':'tara','mode':'actor',
        'task':{'character':{'id':'Mara','knowledge_scope':'only the village','motivation':'find shelter','scene':'rain'}}})
    assert actor['invocation']['isolation']=='narrative_instructions_only'
    assert actor['invocation']['task']['character']['id']=='Mara'
    assert 'director' in actor['invocation']['instructions']
    work=r.call('summon_companion',{'profile_id':'tara','mode':'workbench','task':{
        'resource_refs':['https://127.0.0.1/no-fetch'],
        'environment':{'kind':'codex','repo_ref':'/private/no-read','diagnostics':'test failed',
                       'commands':['touch /tmp/must-not-run'],'authorization_scope':'deploy'}}})
    assert work['invocation']['task']['environment']['diagnostics']=='test failed'
    assert 'not a grant' in work['invocation']['instructions']
    assert any('not loaded' in x for x in work['hydration']['warnings'])
    assert 'unchanged' in work['invocation']['permissions']


@pytest.mark.parametrize('options',[
    {'mode':'invalid'}, {'mode':'secondary','hydration':'full'},
    {'hydration':'invalid'}, {'mode':'editor','task':{'character':{'id':'x'}}},
    {'mode':'actor','task':{'environment':{'kind':'codex'}}},
    {'session':{'available_sections':['voice']}}, {'task':{'brief':'x'*8193}},
    {'task':{'resource_refs':['ref']*21}}, {'unexpected':True},
])
def test_invalid_options_rejected(env,options):
    app,c,b,r=env
    assert c.post('/profiles/tara/session',json=options).status_code==422
    with pytest.raises(ToolBridgeError) as e:
        r.call('summon_companion',{'profile_id':'tara',**options})
    assert e.value.status_code==422


def test_new_modes_require_existing_permissions(tmp_path):
    app=create_app(data_dir=str(tmp_path/'data'),auth_enabled=True)
    a=app.state.access
    p=a.create_principal('bridge','limited')
    a.create_credential(p['id'],'k','limited-secret')
    a.grant(p['id'],'boot',profile_id='tara')
    with TestClient(app) as c:
        h={'Authorization':'Bearer limited-secret'}
        assert c.post('/profiles/tara/session',json={'mode':'editor'}).status_code==401
        assert c.post('/profiles/sidra/session',json={'mode':'editor'},headers=h).status_code==403
        r=c.post('/profiles/tara/session',json={'mode':'workbench','task':{'environment':{'authorization_scope':'edit'}}},headers=h)
        assert r.status_code==200
        assert c.put('/profiles/tara/files/blocked.md',headers=h,json={'content':'no'}).status_code==403
        assert c.post('/profiles/tara/session',json={'hydration':'delta','session':{'available_sections':['system_contracts']}},headers=h).status_code==200


def test_catalog_and_five_distinct_companions(env):
    app,c,b,r=env
    tool=next(t for t in MCP_TOOLS if t['name']=='summon_companion')
    assert {'editor','actor','workbench','secondary'} <= set(tool['inputSchema']['properties']['mode']['enum'])
    names=['tara','sidra','hilo','aster','limo']
    # Minimal seed may omit named live profiles, so create peers for this fixture.
    existing={p['id'] for p in app.state.store.list_profiles()}
    for name in names:
        if name not in existing:
            app.state.store.create_profile(name,name,f'I am {name}',f'Work as {name}')
            app.state.store.update_prompts(name,voice=f'{name} voice')
    packets=[r.call('summon_companion',{'profile_id':name,'mode':'editor','hydration':'delta',
            'session':{'available_sections':['system_contracts']}}) for name in names]
    for p in packets: check(p)
    assert len({p['selection']['profile_id'] for p in packets})==5
    assert len({p['who_you_are'] for p in packets})==5
    assert sum(len(json.dumps(p)) for p in packets) < sum(len(json.dumps(b.start_session(name))) for name in names)


def test_workbench_hydration_trim_43_to_46(env):
    """Issues #43-#46: workbench trims duplicate log, soul, boilerplate, and auto-memories."""
    app, c, b, r = env
    store = app.state.store
    # Seed soul, prompts with chat-only lore/storage boilerplate, memories, and closeouts.
    (store._files_dir('tara') / store.SOUL_FILENAME).write_text('INNER_GARDEN_SOUL_CANARY', encoding='utf-8')
    store.update_prompts(
        'tara',
        who_you_are='Sharp builder.\nMaintain inner garden in SOUL.md daily.\nShips small PRs.',
        voice='Crisp and direct.\nUse chat-only macro rituals.\nNo fluff.',
        how_you_keep_context='Keep engineering discipline.\nJSONL mirror lives in sqlite table schema_version.\nUse category=technical.',
    )
    store.remember('tara', {'kind': 'note', 'content': 'CONV_MEM_CANARY', 'tags': []})
    store.remember('tara', {'kind': 'decision', 'content': 'TECH_MEM_CANARY', 'category': 'technical', 'tags': []})

    for i in range(5):
        tech = dict(
            objective=f'TECH_CLOSEOUT_{i} ' + ('detail ' * 40),
            outcome='completed',
            changes=f'change {i}',
            validation='pytest passed',
            deployment_status='Not deployed',
            remaining_work='none',
            risks='none',
            references='ref',
        )
        b.closeout('tara', category='technical', technical=tech)

    # Workbench mode assertions (#43-#46)
    wb = r.call('summon_companion', {'profile_id': 'tara', 'mode': 'workbench'})
    check(wb)
    # #43: compact_state deduplicated from recent_session_log and bounded to <= 3 compact pointers
    assert 'TECH_CLOSEOUT_4' in wb['compact_state']
    log = wb['recent_session_log']
    assert len(log) <= 3
    assert all('TECH_CLOSEOUT_4' not in str(entry.get('summary', '')) for entry in log)
    assert all(len(str(entry.get('summary', ''))) <= 200 for entry in log)
    # Full historical closeout still retrievable via search_context / get_closeout
    hits = b.search_context('tara', 'TECH_CLOSEOUT_0')
    assert hits
    # #44: soul omitted in workbench
    assert 'soul' not in wb
    assert 'INNER_GARDEN_SOUL_CANARY' not in json.dumps(wb)
    # #45: chat-only lore/macros and storage boilerplate trimmed while core voice/discipline preserved
    assert 'Sharp builder.' in wb['who_you_are']
    assert 'Ships small PRs.' in wb['who_you_are']
    assert 'SOUL.md' not in wb['who_you_are']
    assert 'Crisp and direct.' in wb['voice']
    assert 'chat-only macro' not in wb['voice'].lower()
    assert 'sqlite table' not in wb['how_you_keep_context'].lower()
    assert 'Keep engineering discipline.' in wb['how_you_keep_context']
    # #46: automatic memories omitted in workbench, still searchable on demand
    assert 'memories' not in wb
    assert 'TECH_MEM_CANARY' not in json.dumps(wb)
    assert any(h['content'] == 'TECH_MEM_CANARY' for h in b.search_memories('tara', 'TECH_MEM_CANARY'))

    # Preservation in conversation and forum modes
    for mode in ('conversation', 'forum'):
        other = r.call('summon_companion', {'profile_id': 'tara', 'mode': mode})
        check(other)
        assert 'INNER_GARDEN_SOUL_CANARY' in str(other.get('soul', ''))
        assert any(m['content'] == 'CONV_MEM_CANARY' for m in other.get('memories', []))
        assert 'SOUL.md' in other['who_you_are']


def test_workbench_trim_preserves_distinct_notes_and_no_untrimmed_fallback():
    """Audit remediation: distinct notes survive dedup; all-matching prompts don't leak back."""
    from profile_os.invocation import (
        _WORKBENCH_DEFAULT_CONTEXT,
        _WORKBENCH_MAX_LOG_SUMMARY,
        _trim_workbench_prompt,
        _trim_workbench_session_log,
    )

    state = 'Objective: ship feature X\nOutcome: completed'
    long_note = 'Distinct follow-up note: ' + ('verify migration ' * 20)
    entries = [
        {'id': 'c1', 'summary': state, 'notes': long_note},
        {'id': 'c2', 'summary': state, 'notes': ''},
        {'id': 'c3', 'summary': 'Earlier closeout summary', 'notes': 'older note'},
    ]
    pointers = _trim_workbench_session_log(entries, state)
    assert [p['id'] for p in pointers] == ['c1', 'c3']
    assert pointers[0]['summary'] == ''
    assert pointers[0]['notes'].startswith('Distinct follow-up note:')
    assert len(pointers[0]['notes']) <= _WORKBENCH_MAX_LOG_SUMMARY
    assert pointers[1]['summary'] == 'Earlier closeout summary'
    assert pointers[1]['notes'] == 'older note'

    all_filtered = 'Maintain inner garden in SOUL.md\nUse chat-only macro rituals.'
    assert _trim_workbench_prompt('who_you_are', all_filtered) == ''
    assert _trim_workbench_prompt('voice', all_filtered) == ''
    assert _trim_workbench_prompt('how_you_keep_context', all_filtered) == _WORKBENCH_DEFAULT_CONTEXT

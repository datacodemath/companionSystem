"""Enter the coordinated gateway, worker, executor and broker cutover."""
import signal

from coordinated import interrupted, main


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    main()

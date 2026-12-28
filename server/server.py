"""Entry point: python server.py [path/to/.env]"""
import logging
import sys
from pathlib import Path

from s3server.checksums import ACCELERATED
from s3server.config import Config
from s3server.handler import Server
from s3server.storage import Storage


def main():
    config = Config.load(sys.argv[1] if len(sys.argv) > 1 else Path(__file__).with_name(".env"))
    logging.basicConfig(level=config.log_level, format="%(asctime)s %(levelname)s %(message)s")
    log = logging.getLogger("s3server")
    if not ACCELERATED:
        log.warning("awscrt is not installed: CRC32C/CRC64NVME checksums will be slow "
                    "(pip install -r requirements.txt)")
    storage = Storage(config.root, config.fsync)
    server = Server(config, storage)
    log.info("Serving %s at http://%s:%s%s", storage.root, config.host, server.server_port, config.route)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("Stopping")
    finally:
        server.server_close()
        storage.close()


if __name__ == "__main__":
    main()

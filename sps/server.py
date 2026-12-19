import argparse
import contextlib
import logging
from sps import Node

def main():
  with contextlib.suppress(KeyboardInterrupt):
    parser = argparse.ArgumentParser(description="Launches an SPS Node in sever mode", allow_abbrev=False, formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    parser.add_argument("--server_port", type=int, default=8080, help="The port that this server will listen on")
    parser.add_argument("--parent_ip", default=None, help="The ip address of a server to which this server should connect")
    parser.add_argument("--parent_port", type=int, default=8080, help="The port of a a server to which this server should connect")
    parser.add_argument("--parent_reconnect_timeout_s", type=int, default=2, help="The time in seconds to wait between parent connect/reconnect attempts")
    parser.add_argument("-v", "--verbose", action="count", default=0, help="Increase output verbosity: -v for INFO, -vv for DEBUG")
    args = parser.parse_args()
    logging.basicConfig(
      level={0: logging.WARNING, 1: logging.INFO, 2: logging.DEBUG}.get(args.verbose, logging.DEBUG),
      format="%(asctime)s - %(levelname)s - %(message)s",
      datefmt="%H:%M:%S",
    )
    del args.verbose

    Node(**vars(args)).join()
  
if __name__ == "__main__":
  main()

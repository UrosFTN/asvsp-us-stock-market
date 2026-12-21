"""Replayer: sends an archived trading day from HDFS /raw/stream back into Kafka.

KT2 skeleton. The time shift below is final; reading the archive is added in KT3,
when the archive format exists.

Rules agreed in the design session:
  * events are sent to the same topics as the live producers (trades, quotes, bars, news);
  * every message gets the header source=replay, so the archiving query skips it;
  * event time is shifted to "now", keeping the original gaps (or shorter ones with a
    speed-up factor); the original time is kept in the field orig_t.
"""
import os
import sys
from datetime import datetime

from common import setup_logging


def shift_time(original: datetime, first_original: datetime, replay_start: datetime,
               speed: float) -> datetime:
    """Maps an archived event time onto the replay clock.

    The first archived event lands on replay_start; later events keep their distance
    to the first one, divided by the speed-up factor.
    """
    if speed <= 0:
        raise ValueError("speed must be positive")
    return replay_start + (original - first_original) / speed


def main() -> None:
    log = setup_logging("replayer")
    day = os.getenv("REPLAY_DATE", "")
    speed = float(os.getenv("REPLAY_SPEED", "1"))
    log.info("Replay of %s at %sx requested", day or "(no date set)", speed)
    log.warning("Replayer is a KT2 skeleton: reading the HDFS archive is implemented in KT3.")
    sys.exit(0)


if __name__ == "__main__":
    main()

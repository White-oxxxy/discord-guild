from collections.abc import Sequence

from adaptix import Provider
from adaptix.conversion import get_converter


def model_converter[Source, Target](
    src: type[Source],
    dst: type[Target],
    *,
    recipe: Sequence[Provider] = (),
) -> staticmethod[[Source], Target]:
    return staticmethod(
        get_converter(
            src=src,
            dst=dst,
            recipe=recipe,
        )
    )

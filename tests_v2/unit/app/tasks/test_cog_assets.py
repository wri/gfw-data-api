from typing import Any, Dict

import pytest
from pydantic import ValidationError

from app.models.pydantic.creation_options import COGCreationOptions
from app.tasks.cog_assets import create_cogify_job
from tests_v2.utils import void_coroutine

CREATION_OPTIONS: Dict[str, Any] = {
    "implementation": "default",
    "block_size": 1024,
    "source_asset_id": "s3://bucket/dataset/v1/tiles.geojson",
}


async def _get_command(**options):
    job = await create_cogify_job(
        "dataset",
        "v1",
        COGCreationOptions(**CREATION_OPTIONS, **options),
        void_coroutine,
    )
    return job.command


@pytest.mark.asyncio
@pytest.mark.parametrize("options", [{}, {"predictor": None}])
async def test_no_predictor_by_default(options):
    assert "--predictor" not in await _get_command(**options)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "predictor, expected",
    [("auto", "auto"), ("2", "2"), (2, "2"), ("3", "3"), (3, "3")],
)
async def test_predictor_is_passed_to_script(predictor, expected):
    command = await _get_command(predictor=predictor)
    assert command[command.index("--predictor") + 1] == expected


@pytest.mark.parametrize("predictor", ["off", "", 1, 4, "yes", True, 2.0])
def test_invalid_predictors_are_rejected(predictor):
    with pytest.raises(ValidationError):
        COGCreationOptions(**CREATION_OPTIONS, predictor=predictor)

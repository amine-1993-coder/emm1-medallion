"""The list of source CSVs that land in Bronze."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from .common import EMM1_ROOT, NN_RANKS


@dataclass(frozen=True)
class Source:
    name: str  # short table name used for the Parquet copy
    rel: str  # path inside the E-MM1 repo
    split: str

    @property
    def local(self) -> Path:
        return EMM1_ROOT / self.rel

    @property
    def bronze_csv_key(self) -> str:
        return f"bronze/tables/csv/{self.rel.replace('datasets/', '')}"

    @property
    def bronze_parquet_rel(self) -> str:
        return f"bronze/tables/parquet/{self.name}.parquet"


def sources() -> list[Source]:
    out = [
        Source("text_infos_100m", "datasets/e-mm1_100m/infos/text.csv", "100m"),
        Source("image_infos_100m", "datasets/e-mm1_100m/infos/image.csv", "100m"),
        Source("points_infos_100m", "datasets/e-mm1_100m/infos/points.csv", "100m"),
    ]
    out += [
        Source(f"nn_{k}_data_groups", f"datasets/e-mm1_100m/nn_{k}/data_groups.csv", "100m")
        for k in NN_RANKS
    ]
    out += [
        Source("triplets_1m", "datasets/e-mm1_1m/triplets.csv", "1m"),
        Source("annotation_mapping_1m", "datasets/e-mm1_1m/annotation_mapping.csv", "1m"),
        Source("text_infos_1m", "datasets/e-mm1_1m/infos/text.csv", "1m"),
        Source("image_infos_1m", "datasets/e-mm1_1m/infos/image.csv", "1m"),
        Source("points_infos_1m", "datasets/e-mm1_1m/infos/points.csv", "1m"),
    ]
    return out


def lfs_include() -> str:
    """Comma-separated --include value for `git lfs pull`."""
    return ",".join(s.rel for s in sources())

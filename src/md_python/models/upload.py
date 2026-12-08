from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any, Dict, List, Literal, Optional, Union
from uuid import UUID

from pydantic import StringConstraints
from pydantic.dataclasses import dataclass as pydantic_dataclass

from .dataset import Dataset
from .metadata import ExperimentDesign, SampleMetadata


class Source(StrEnum):
    """Which pipeline/format produced the uploaded result files."""

    diann_tabular = "diann_tabular"  # DIA-NN tabular report output
    tims_diann = "tims_diann"  # timsTOF DIA-NN output
    spectronaut = "spectronaut"  # Spectronaut output
    maxquant = "maxquant"  # MaxQuant output
    md_format = "md_format"  # Mass Dynamics generic protein/peptide format
    md_format_gene = "md_format_gene"  # Mass Dynamics gene-level format
    md_format_metabolite = "md_format_metabolite"  # Mass Dynamics metabolite format


class LabellingMethod(StrEnum):
    """Quantification labelling method."""

    lfq = "lfq"  # label-free
    tmt = "tmt"  # TMT


CREATED_VIA_API = "api"

# created_via for an upload an AI agent creates: "ai-" followed by the agent's name in lowercase
# letters, digits and hyphens, e.g. "ai-my-agent". Mass Dynamics marks these "Created by AI".
AiCreatedVia = Annotated[
    str,
    StringConstraints(pattern=r"^ai-[a-z0-9]+(-[a-z0-9]+)*$", max_length=100),
]

# How an upload was created: "api" (what client.uploads.create sends when it's not set), or an
# AI agent's AiCreatedVia.
CreatedVia = Union[Literal["api"], AiCreatedVia]


class Status(StrEnum):
    draft = "draft"
    processing = "processing"
    verifying = "verifying"
    investigating = "investigating"
    completed = "completed"
    cancelled = "cancelled"
    processing_failed = "processing_failed"


@pydantic_dataclass
@dataclass
class Upload:
    name: str
    source: Source
    id: Optional[UUID] = None
    description: Optional[str] = None
    experiment_design: Optional[ExperimentDesign] = None
    labelling_method: Optional[LabellingMethod] = None
    s3_bucket: Optional[str] = None
    s3_prefix: Optional[str] = None
    filenames: Optional[List[str]] = None
    file_location: Optional[str] = None
    sample_metadata: Optional[SampleMetadata] = None
    created_at: Optional[datetime] = None
    status: Optional[Status] = None
    intensity_dataset: Optional[Dataset] = None
    tags: Optional[List[str]] = None
    # How the upload was created, checked when the Upload is built; client.uploads.create sends
    # "api" when this is None. Set it to "ai-<agent name>" when an AI agent creates the upload.
    created_via: Optional[CreatedVia] = None

    def __str__(self) -> str:
        lines = [f"Upload: {self.name}"]
        if self.id:
            lines.append(f"ID: {self.id}")
        if self.description:
            lines.append(f"Description: {self.description}")
        lines.append(f"Source: {self.source}")
        if self.status:
            lines.append(f"Status: {self.status}")
        if self.labelling_method:
            lines.append(f"Labelling Method: {self.labelling_method}")
        if self.created_at:
            lines.append(f"Created: {self.created_at}")
        if self.s3_bucket:
            lines.append(f"S3 Bucket: {self.s3_bucket}")
        if self.s3_prefix:
            lines.append(f"S3 Prefix: {self.s3_prefix}")
        if self.filenames:
            lines.append(f"Files: {len(self.filenames)} files")
        if self.tags:
            lines.append(f"Tags: {', '.join(self.tags)}")
        if self.created_via:
            lines.append(f"Created Via: {self.created_via}")
        if self.experiment_design:
            lines.append("Experiment Design:")
            lines.append(str(self.experiment_design))
        if self.sample_metadata:
            lines.append("Sample Metadata:")
            lines.append(str(self.sample_metadata))
        return "\n".join(lines)

    @classmethod
    def _parse_iso_datetime(cls, datetime_str: Optional[str]) -> Optional[datetime]:
        if datetime_str is not None and isinstance(datetime_str, str):
            return datetime.fromisoformat(datetime_str.replace("Z", "+00:00"))
        return None

    @classmethod
    def from_json(cls, data: Dict[str, Any]) -> "Upload":
        created_at = cls._parse_iso_datetime(data.get("created_at"))

        return cls(
            id=UUID(data.get("id")) if data.get("id") else None,
            name=data.get("name", ""),
            description=data.get("description"),
            labelling_method=data.get("labelling_method"),
            source=data.get("source", ""),
            s3_bucket=(
                data.get("s3_bucket") if data.get("s3_bucket") is not None else ""
            ),
            s3_prefix=data.get("s3_prefix"),
            filenames=(
                data.get("filenames") if data.get("filenames") is not None else []
            ),
            file_location=data.get("file_location"),
            experiment_design=(
                ExperimentDesign(data=data.get("experiment_design", []))
                if data.get("experiment_design") is not None
                else None
            ),
            sample_metadata=(
                SampleMetadata(data=data.get("sample_metadata", []))
                if data.get("sample_metadata") is not None
                else None
            ),
            created_at=created_at,
            status=data.get("status"),
            intensity_dataset=(
                Dataset.from_json(data.get("intensity_dataset", {}))
                if data.get("intensity_dataset") is not None
                else None
            ),
            tags=data.get("tags"),
            created_via=data.get("created_via"),
        )

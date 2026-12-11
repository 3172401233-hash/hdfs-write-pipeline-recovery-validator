"""Pipeline registry and pipeline token lifecycle."""

from __future__ import annotations

from typing import List, Optional

from .bounded import ResourceInventory
from .errors import PipelineFenced
from .models import BlockRecord, Lease, Pipeline, PipelineState


class PipelineManager:
    def __init__(self, inventory: ResourceInventory) -> None:
        self.inventory = inventory
        self._sequence = 0

    def create(
        self,
        block: BlockRecord,
        lease: Lease,
        node_ids: List[str],
        now_ms: float,
    ) -> Pipeline:
        self._sequence += 1
        pipeline_id = f"pipe-{self._sequence:04d}"
        pipeline = Pipeline(
            pipeline_id=pipeline_id,
            block_id=block.block_id,
            generation_stamp=block.generation_stamp,
            epoch=self._sequence,
            lease_id=lease.lease_id,
            lease_epoch=lease.epoch,
            node_ids=list(node_ids),
            state=PipelineState.ACTIVE,
            created_ms=now_ms,
        )
        self.inventory.pipelines.put(pipeline_id, pipeline)
        return pipeline

    def get(self, pipeline_id: str) -> Optional[Pipeline]:
        return self.inventory.pipelines.get(pipeline_id)

    def require_active(self, pipeline_id: str, epoch: int) -> Pipeline:
        pipeline = self.inventory.pipelines.get(pipeline_id)
        if pipeline is None:
            raise PipelineFenced("unknown pipeline", details={"pipeline_id": pipeline_id})
        if pipeline.epoch != epoch:
            raise PipelineFenced(
                "pipeline epoch mismatch",
                details={
                    "pipeline_id": pipeline_id,
                    "provided_epoch": epoch,
                    "current_epoch": pipeline.epoch,
                },
            )
        if pipeline.state == PipelineState.FENCED or pipeline.state == PipelineState.CLOSED:
            raise PipelineFenced(
                "pipeline is fenced or closed",
                details={"pipeline_id": pipeline_id, "state": pipeline.state.value},
            )
        return pipeline

    def save(self, pipeline: Pipeline) -> None:
        self.inventory.pipelines.put(pipeline.pipeline_id, pipeline)

    def fence_block(self, block_id: str, now_ms: float) -> List[Pipeline]:
        fenced = []
        for pipeline in list(self.inventory.pipelines.values()):
            if pipeline.block_id != block_id:
                continue
            if pipeline.state in (PipelineState.CLOSED, PipelineState.FENCED):
                continue
            pipeline.state = PipelineState.FENCED
            pipeline.broken_ms = now_ms
            self.save(pipeline)
            fenced.append(pipeline)
        return fenced

    def close(self, pipeline: Pipeline, now_ms: float) -> Pipeline:
        pipeline.state = PipelineState.CLOSED
        pipeline.broken_ms = now_ms
        self.save(pipeline)
        return pipeline

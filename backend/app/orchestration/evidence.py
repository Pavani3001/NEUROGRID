"""Evidence evaluation, provenance checking, and contradiction detection."""

import logging
import uuid
from typing import Dict, List, Optional, Sequence

from app.orchestration.collaboration_schemas import (
    AgentFinding,
    EvidenceAssessment,
    EvidenceReference,
    EvidenceStatus,
)
from app.services.elasticsearch_index_service import (
    EVIDENCE_INDEX,
    FINDINGS_INDEX,
    ElasticsearchIndexService,
    SearchHit,
)
from app.services.elasticsearch_vector_service import ElasticsearchVectorService

logger = logging.getLogger("neurogrid.evidence")


class EvidenceEvaluator:
    """Evaluates claim-to-evidence links, provenance, and contradictions."""

    def __init__(
        self,
        index_service: Optional[ElasticsearchIndexService] = None,
        vector_service: Optional[ElasticsearchVectorService] = None,
    ) -> None:
        self._index_service = index_service
        self._vector_service = vector_service

    def evaluate_finding(
        self,
        finding: AgentFinding,
        all_findings: Sequence[AgentFinding] = (),
    ) -> EvidenceAssessment:
        """Assess evidence support and contradictions without fabricating scores."""
        evidence_by_id: Dict[uuid.UUID, EvidenceReference] = {
            ev.evidence_id: ev for ev in finding.evidence_refs
        }

        verified_ids: List[uuid.UUID] = []
        unverified_ids: List[uuid.UUID] = []
        unsupported_claim_ids: List[uuid.UUID] = []
        missing_evidence_claim_ids: List[uuid.UUID] = []
        notes: List[str] = []

        for ev in finding.evidence_refs:
            has_ref = bool(ev.source_ref and ev.source_ref.strip())
            if ev.verification_status == "verified" and has_ref:
                verified_ids.append(ev.evidence_id)
            else:
                unverified_ids.append(ev.evidence_id)
                if ev.verification_status == "verified" and not has_ref:
                    notes.append(
                        f"Evidence {ev.evidence_id} marked verified without source_ref."
                    )

        for claim in finding.claims:
            if not claim.evidence_ids:
                unsupported_claim_ids.append(claim.claim_id)
                missing_evidence_claim_ids.append(claim.claim_id)
                continue

            linked = [evidence_by_id.get(eid) for eid in claim.evidence_ids]
            if any(item is None for item in linked):
                missing_evidence_claim_ids.append(claim.claim_id)
                unsupported_claim_ids.append(claim.claim_id)
                continue

            if not all(
                item is not None
                and item.verification_status == "verified"
                and bool(item.source_ref and item.source_ref.strip())
                for item in linked
            ):
                unsupported_claim_ids.append(claim.claim_id)

        # Detect contradictions across findings sharing a subject_key
        contradicting_ids: List[uuid.UUID] = []
        for other in all_findings:
            if other.finding_id == finding.finding_id:
                continue
            for c1 in finding.claims:
                if not c1.subject_key or c1.polarity == "neutral":
                    continue
                for c2 in other.claims:
                    if (
                        c2.subject_key == c1.subject_key
                        and c2.polarity != "neutral"
                        and c2.polarity != c1.polarity
                    ):
                        if other.finding_id not in contradicting_ids:
                            contradicting_ids.append(other.finding_id)
                        notes.append(
                            f"Contradiction on '{c1.subject_key}' with finding {other.finding_id}."
                        )

        status: EvidenceStatus
        if contradicting_ids:
            status = "conflicting"
        elif missing_evidence_claim_ids or unsupported_claim_ids:
            status = "insufficient"
        elif not finding.evidence_refs or unverified_ids:
            status = "unverified"
        else:
            status = "verified"

        return EvidenceAssessment(
            finding_id=finding.finding_id,
            status=status,
            unsupported_claim_ids=unsupported_claim_ids,
            missing_evidence_claim_ids=missing_evidence_claim_ids,
            contradicting_finding_ids=contradicting_ids,
            unverified_evidence_ids=unverified_ids,
            verified_evidence_ids=verified_ids,
            notes=notes,
        )

    async def retrieve_supporting_evidence(
        self,
        *,
        query_text: str,
        task_id: uuid.UUID,
        limit: int = 10,
        query_vector: Optional[Sequence[float]] = None,
    ) -> List[SearchHit]:
        """Query Elasticsearch for task-scoped evidence/findings, degrading safely if unavailable."""
        if self._index_service is None and self._vector_service is None:
            return []

        hits: List[SearchHit] = []
        seen_ids: set[str] = set()
        task_filter = {"task_id": str(task_id)}

        if self._index_service is not None:
            try:
                resp_ev = await self._index_service.search(
                    EVIDENCE_INDEX,
                    query_text=query_text,
                    filters=task_filter,
                    limit=limit,
                )
                resp_fn = await self._index_service.search(
                    FINDINGS_INDEX,
                    query_text=query_text,
                    filters=task_filter,
                    limit=limit,
                )
                for h in list(resp_ev.hits) + list(resp_fn.hits):
                    if h.id not in seen_ids:
                        seen_ids.add(h.id)
                        hits.append(h)
            except Exception as exc:
                logger.warning(
                    "Elasticsearch evidence retrieval degraded (%s)", type(exc).__name__
                )

        if (
            self._vector_service is not None
            and query_vector is not None
            and query_text.strip()
        ):
            try:
                vec_resp = await self._vector_service.hybrid_search(
                    query_text=query_text,
                    query_vector=query_vector,
                    filters=task_filter,
                    k=min(limit, 10),
                    num_candidates=max(limit * 3, 20),
                    limit=limit,
                )
                for h in vec_resp.hits:
                    if h.id not in seen_ids:
                        seen_ids.add(h.id)
                        hits.append(h)
            except Exception as exc:
                logger.warning(
                    "Elasticsearch vector retrieval degraded (%s)", type(exc).__name__
                )

        return hits[:limit]

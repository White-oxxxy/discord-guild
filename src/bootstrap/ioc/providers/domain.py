from dishka import Provider, Scope, provide

from src.domain.factories.member_reassessment import MemberReassessmentFactory
from src.domain.factories.member_reconciliation import MemberReconciliationEventFactory
from src.domain.policies.member_evidence import MemberEvidencePolicy
from src.domain.policies.member_reassessment import MemberReassessmentPolicy
from src.domain.validators.member_reconciliation import MemberReconciliationValidator


class DomainProvider(Provider):
    scope = Scope.APP

    reconciliation_validator = provide(MemberReconciliationValidator)
    evidence_policy = provide(MemberEvidencePolicy)
    reconciliation_factory = provide(MemberReconciliationEventFactory)
    reassessment_policy = provide(MemberReassessmentPolicy)
    reassessment_factory = provide(MemberReassessmentFactory)

/** Typed GraphQL contracts matching backend/app/graphql/types.py & inputs.py. */

export interface GraphQLErrorDetail {
  code: string;
  message: string;
  field?: string | null;
  correlationId?: string | null;
}

export interface PaginationInfo {
  offset: number;
  limit: number;
  totalCount: number;
  hasNextPage: boolean;
}

export interface PaginationInput {
  offset?: number;
  limit?: number;
}

export interface Agent {
  id: string;
  name: string;
  description?: string | null;
  role: string;
  systemPrompt: string;
  modelProvider: string;
  modelName: string;
  configuration: Record<string, unknown>;
  isActive: boolean;
  createdAt: string;
  updatedAt: string;
}

export interface PaginatedAgents {
  items: Agent[];
  pageInfo: PaginationInfo;
}

export interface WorkflowDependency {
  dependsOnStepId: string;
  outputMapping: Record<string, unknown>;
}

export interface WorkflowStep {
  stepId: string;
  name: string;
  agentId: string;
  requiredCapabilities: string[];
  dependencies: WorkflowDependency[];
  inputContract: Record<string, unknown>;
  outputContract: Record<string, unknown>;
  timeoutSeconds: number;
}

export interface WorkflowLimits {
  maxSteps: number;
  maxConcurrency: number;
}

export interface Workflow {
  id: string;
  name: string;
  description?: string | null;
  status: string;
  steps: WorkflowStep[];
  limits: WorkflowLimits;
  configuration: Record<string, unknown>;
  createdAt: string;
  updatedAt: string;
}

export interface PaginatedWorkflows {
  items: Workflow[];
  pageInfo: PaginationInfo;
}

export interface PlannedAgentTask {
  plannedTaskId: string;
  taskId: string;
  correlationId: string;
  workflowId: string;
  stepId: string;
  stepName: string;
  agentId: string;
  stageIndex: number;
  dependsOnStepIds: string[];
  timeoutSeconds: number;
}

export interface WorkflowExecutionPlan {
  planId: string;
  taskId: string;
  correlationId: string;
  workflowId: string;
  orderedStepIds: string[];
  stages: PlannedAgentTask[][];
  totalSteps: number;
  maxConcurrency: number;
}

export interface WorkflowValidationResult {
  valid: boolean;
  orderedStepIds: string[];
  waves: string[][];
  errors: GraphQLErrorDetail[];
}

export interface Task {
  id: string;
  title: string;
  description?: string | null;
  status: string;
  priority: number;
  createdAt: string;
  updatedAt: string;
  completedAt?: string | null;
}

export interface PaginatedTasks {
  items: Task[];
  pageInfo: PaginationInfo;
}

export interface AgentExecution {
  id: string;
  taskId: string;
  agentId: string;
  workflowId?: string | null;
  status: string;
  inputData: Record<string, unknown>;
  outputData?: Record<string, unknown> | null;
  errorMessage?: string | null;
  startedAt?: string | null;
  completedAt?: string | null;
  createdAt: string;
}

export interface PaginatedExecutions {
  items: AgentExecution[];
  pageInfo: PaginationInfo;
}

export type EvidenceStatus = "verified" | "unverified" | "insufficient" | "conflicting";

export interface EvidenceReference {
  evidenceId: string;
  sourceType: string;
  sourceRef?: string | null;
  excerpt?: string | null;
  verificationStatus: EvidenceStatus | string;
  provenance: string;
}

export interface Claim {
  claimId: string;
  statement: string;
  subjectKey?: string | null;
  polarity: string;
  evidenceIds: string[];
  confidence?: number | null;
}

export interface AgentFinding {
  findingId: string;
  taskId: string;
  executionId: string;
  agentId: string;
  correlationId: string;
  conclusion: string;
  claims: Claim[];
  evidenceRefs: EvidenceReference[];
  confidence?: number | null;
  limitations: string[];
  assumptions: string[];
  uncertainty?: string | null;
  revisionNumber: number;
  createdAt: string;
}

export interface EvidenceAssessment {
  findingId: string;
  status: EvidenceStatus | string;
  unsupportedClaimIds: string[];
  missingEvidenceClaimIds: string[];
  contradictingFindingIds: string[];
  unverifiedEvidenceIds: string[];
  verifiedEvidenceIds: string[];
  notes: string[];
}

export interface AgentReview {
  reviewId: string;
  findingId: string;
  reviewerAgentId: string;
  approved: boolean;
  assessment: EvidenceAssessment;
  comments?: string | null;
  createdAt: string;
}

export interface RevisionRequest {
  revisionId: string;
  findingId: string;
  taskId: string;
  targetAgentId: string;
  requestedByAgentId: string;
  correlationId: string;
  attemptNumber: number;
  reasons: string[];
  createdAt: string;
}

export interface CollaborationRound {
  roundNumber: number;
  findingIds: string[];
  reviews: AgentReview[];
  revisionRequests: RevisionRequest[];
}

export interface CollaborationSummary {
  taskId: string;
  correlationId: string;
  status: string;
  roundsCompleted: number;
  totalFindings: number;
  totalReviews: number;
  totalRevisions: number;
  assessments: EvidenceAssessment[];
  incompleteReason?: string | null;
  rounds: CollaborationRound[];
}

export interface HealthIntegrationStatus {
  name: string;
  status: string;
  detail?: string | null;
  latencyMs?: number | null;
}

export interface HealthStatus {
  status: string;
  service: string;
  version: string;
  environment: string;
  timestamp: string;
  integrations: HealthIntegrationStatus[];
}

export interface OperationResult {
  success: boolean;
  message: string;
  correlationId?: string | null;
  error?: GraphQLErrorDetail | null;
  agent?: Agent | null;
  workflow?: Workflow | null;
  task?: Task | null;
  executionPlan?: WorkflowExecutionPlan | null;
  finding?: AgentFinding | null;
  review?: AgentReview | null;
  revisionRequest?: RevisionRequest | null;
}

export interface TaskUpdateEvent {
  eventId: string;
  eventType: string;
  taskId: string;
  correlationId: string;
  timestamp: string;
  source: string;
  payload: Record<string, unknown>;
}

export interface ExecutionUpdateEvent {
  eventId: string;
  eventType: string;
  taskId: string;
  executionId?: string | null;
  correlationId: string;
  timestamp: string;
  source: string;
  payload: Record<string, unknown>;
}

export interface WorkflowUpdateEvent {
  eventId: string;
  eventType: string;
  workflowId: string;
  taskId: string;
  correlationId: string;
  timestamp: string;
  source: string;
  payload: Record<string, unknown>;
}

export interface CollaborationUpdateEvent {
  eventId: string;
  eventType: string;
  taskId: string;
  executionId?: string | null;
  correlationId: string;
  timestamp: string;
  source: string;
  payload: Record<string, unknown>;
}

// --- Input Types ---

export interface CreateAgentInput {
  name: string;
  role: string;
  systemPrompt: string;
  modelProvider: string;
  modelName: string;
  description?: string | null;
  configuration?: Record<string, unknown> | null;
  isActive?: boolean;
}

export interface UpdateAgentInput {
  name?: string | null;
  role?: string | null;
  systemPrompt?: string | null;
  modelProvider?: string | null;
  modelName?: string | null;
  description?: string | null;
  configuration?: Record<string, unknown> | null;
  isActive?: boolean | null;
}

export interface WorkflowAgentInput {
  agentId: string;
  name: string;
  role: string;
  capabilities?: string[];
  enabled?: boolean;
}

export interface WorkflowDependencyInput {
  dependsOnStepId: string;
  outputMapping?: Record<string, unknown> | null;
}

export interface WorkflowStepInput {
  stepId: string;
  name: string;
  agentId: string;
  requiredCapabilities?: string[];
  dependencies?: WorkflowDependencyInput[];
  inputContract?: Record<string, unknown> | null;
  outputContract?: Record<string, unknown> | null;
  timeoutSeconds?: number;
}

export interface WorkflowLimitsInput {
  maxSteps?: number;
  maxConcurrency?: number;
}

export interface WorkflowDefinitionInput {
  workflowId?: string | null;
  name: string;
  description?: string | null;
  agents: WorkflowAgentInput[];
  steps: WorkflowStepInput[];
  limits?: WorkflowLimitsInput | null;
}

export interface CreateWorkflowInput {
  name: string;
  description?: string | null;
  status?: string;
  definition: WorkflowDefinitionInput;
}

export interface UpdateWorkflowInput {
  name?: string | null;
  description?: string | null;
  status?: string | null;
  definition?: WorkflowDefinitionInput | null;
}

export interface StartWorkflowInput {
  workflowId: string;
  taskTitle: string;
  taskDescription?: string | null;
  priority?: number;
  correlationId?: string | null;
}

export interface EvidenceReferenceInput {
  sourceType: string;
  provenance: string;
  sourceRef?: string | null;
  excerpt?: string | null;
  verificationStatus?: string;
}

export interface ClaimInput {
  statement: string;
  subjectKey?: string | null;
  polarity?: string;
  evidenceIds?: string[];
  confidence?: number | null;
}

export interface SubmitFindingInput {
  findingId?: string | null;
  taskId: string;
  executionId: string;
  agentId: string;
  correlationId?: string | null;
  conclusion: string;
  claims?: ClaimInput[];
  evidenceRefs?: EvidenceReferenceInput[];
  confidence?: number | null;
  limitations?: string[];
  assumptions?: string[];
  uncertainty?: string | null;
  revisionNumber?: number;
}

export interface ReviewFindingInput {
  taskId: string;
  executionId: string;
  findingId: string;
  reviewerAgentId: string;
  allowSelfReview?: boolean;
  comments?: string | null;
}

export interface RequestRevisionInput {
  taskId: string;
  executionId: string;
  findingId: string;
  reviewerAgentId: string;
  attemptNumber?: number;
  allowSelfReview?: boolean;
  comments?: string | null;
}

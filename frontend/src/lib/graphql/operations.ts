/** Typed GraphQL query, mutation, and subscription documents and helpers. */

import { executeGraphQL, subscribeGraphQL, type SubscriptionHandlers } from "./client";
import type {
  Agent,
  AgentExecution,
  AgentFinding,
  AgentReview,
  CollaborationSummary,
  CollaborationUpdateEvent,
  CreateAgentInput,
  CreateWorkflowInput,
  ExecutionUpdateEvent,
  HealthStatus,
  OperationResult,
  PaginatedAgents,
  PaginatedExecutions,
  PaginatedTasks,
  PaginatedWorkflows,
  PaginationInput,
  RequestRevisionInput,
  ReviewFindingInput,
  StartWorkflowInput,
  SubmitFindingInput,
  Task,
  TaskUpdateEvent,
  UpdateAgentInput,
  UpdateWorkflowInput,
  Workflow,
  WorkflowDefinitionInput,
  WorkflowUpdateEvent,
  WorkflowValidationResult,
} from "./types";

// ============================================================================
// GraphQL Documents
// ============================================================================

export const SYSTEM_HEALTH_QUERY = /* GraphQL */ `
  query SystemHealth {
    systemHealth {
      status
      service
      version
      environment
      timestamp
      integrations {
        name
        status
        detail
        latencyMs
      }
    }
  }
`;

export const LIST_AGENTS_QUERY = /* GraphQL */ `
  query ListAgents($activeOnly: Boolean!, $pagination: PaginationInput) {
    agents(activeOnly: $activeOnly, pagination: $pagination) {
      items {
        id
        name
        description
        role
        systemPrompt
        modelProvider
        modelName
        configuration
        isActive
        createdAt
        updatedAt
      }
      pageInfo {
        offset
        limit
        totalCount
        hasNextPage
      }
    }
  }
`;

export const GET_AGENT_QUERY = /* GraphQL */ `
  query GetAgent($id: String!) {
    agent(id: $id) {
      id
      name
      description
      role
      systemPrompt
      modelProvider
      modelName
      configuration
      isActive
      createdAt
      updatedAt
    }
  }
`;

export const LIST_WORKFLOWS_QUERY = /* GraphQL */ `
  query ListWorkflows($status: String, $pagination: PaginationInput) {
    workflows(status: $status, pagination: $pagination) {
      items {
        id
        name
        description
        status
        steps {
          stepId
          name
          agentId
          requiredCapabilities
          dependencies {
            dependsOnStepId
            outputMapping
          }
          inputContract
          outputContract
          timeoutSeconds
        }
        limits {
          maxSteps
          maxConcurrency
        }
        configuration
        createdAt
        updatedAt
      }
      pageInfo {
        offset
        limit
        totalCount
        hasNextPage
      }
    }
  }
`;

export const GET_WORKFLOW_QUERY = /* GraphQL */ `
  query GetWorkflow($id: String!) {
    workflow(id: $id) {
      id
      name
      description
      status
      steps {
        stepId
        name
        agentId
        requiredCapabilities
        dependencies {
          dependsOnStepId
          outputMapping
        }
        inputContract
        outputContract
        timeoutSeconds
      }
      limits {
        maxSteps
        maxConcurrency
      }
      configuration
      createdAt
      updatedAt
    }
  }
`;

export const VALIDATE_WORKFLOW_QUERY = /* GraphQL */ `
  query ValidateWorkflow($input: WorkflowDefinitionInput!) {
    validateWorkflow(input: $input) {
      valid
      orderedStepIds
      waves
      errors {
        code
        message
        field
        correlationId
      }
    }
  }
`;

export const LIST_TASKS_QUERY = /* GraphQL */ `
  query ListTasks($status: String, $pagination: PaginationInput) {
    tasks(status: $status, pagination: $pagination) {
      items {
        id
        title
        description
        status
        priority
        createdAt
        updatedAt
        completedAt
      }
      pageInfo {
        offset
        limit
        totalCount
        hasNextPage
      }
    }
  }
`;

export const GET_TASK_QUERY = /* GraphQL */ `
  query GetTask($id: String!) {
    task(id: $id) {
      id
      title
      description
      status
      priority
      createdAt
      updatedAt
      completedAt
    }
  }
`;

export const TASK_EXECUTIONS_QUERY = /* GraphQL */ `
  query TaskExecutions($taskId: String!, $pagination: PaginationInput) {
    taskExecutions(taskId: $taskId, pagination: $pagination) {
      items {
        id
        taskId
        agentId
        workflowId
        status
        inputData
        outputData
        errorMessage
        startedAt
        completedAt
        createdAt
      }
      pageInfo {
        offset
        limit
        totalCount
        hasNextPage
      }
    }
  }
`;

export const GET_EXECUTION_QUERY = /* GraphQL */ `
  query GetExecution($id: String!) {
    execution(id: $id) {
      id
      taskId
      agentId
      workflowId
      status
      inputData
      outputData
      errorMessage
      startedAt
      completedAt
      createdAt
    }
  }
`;

export const EXECUTION_FINDINGS_QUERY = /* GraphQL */ `
  query ExecutionFindings($executionId: String!) {
    executionFindings(executionId: $executionId) {
      findingId
      taskId
      executionId
      agentId
      correlationId
      conclusion
      claims {
        claimId
        statement
        subjectKey
        polarity
        evidenceIds
        confidence
      }
      evidenceRefs {
        evidenceId
        sourceType
        sourceRef
        excerpt
        verificationStatus
        provenance
      }
      confidence
      limitations
      assumptions
      uncertainty
      revisionNumber
      createdAt
    }
  }
`;

export const EXECUTION_REVIEWS_QUERY = /* GraphQL */ `
  query ExecutionReviews($executionId: String!) {
    executionReviews(executionId: $executionId) {
      reviewId
      findingId
      reviewerAgentId
      approved
      assessment {
        findingId
        status
        unsupportedClaimIds
        missingEvidenceClaimIds
        contradictingFindingIds
        unverifiedEvidenceIds
        verifiedEvidenceIds
        notes
      }
      comments
      createdAt
    }
  }
`;

export const COLLABORATION_SUMMARY_QUERY = /* GraphQL */ `
  query CollaborationSummary($taskId: String!) {
    collaborationSummary(taskId: $taskId) {
      taskId
      correlationId
      status
      roundsCompleted
      totalFindings
      totalReviews
      totalRevisions
      incompleteReason
      assessments {
        findingId
        status
        unsupportedClaimIds
        missingEvidenceClaimIds
        contradictingFindingIds
        unverifiedEvidenceIds
        verifiedEvidenceIds
        notes
      }
      rounds {
        roundNumber
        findingIds
        reviews {
          reviewId
          findingId
          reviewerAgentId
          approved
          comments
          createdAt
          assessment {
            findingId
            status
            notes
          }
        }
        revisionRequests {
          revisionId
          findingId
          taskId
          targetAgentId
          requestedByAgentId
          correlationId
          attemptNumber
          reasons
          createdAt
        }
      }
    }
  }
`;

// --- Mutations ---

const OPERATION_ERROR_FIELDS = `
  success
  message
  correlationId
  error {
    code
    message
    field
    correlationId
  }
`;

export const CREATE_AGENT_MUTATION = /* GraphQL */ `
  mutation CreateAgent($input: CreateAgentInput!) {
    createAgent(input: $input) {
      ${OPERATION_ERROR_FIELDS}
      agent {
        id
        name
        description
        role
        systemPrompt
        modelProvider
        modelName
        configuration
        isActive
        createdAt
        updatedAt
      }
    }
  }
`;

export const UPDATE_AGENT_MUTATION = /* GraphQL */ `
  mutation UpdateAgent($id: String!, $input: UpdateAgentInput!) {
    updateAgent(id: $id, input: $input) {
      ${OPERATION_ERROR_FIELDS}
      agent {
        id
        name
        description
        role
        systemPrompt
        modelProvider
        modelName
        configuration
        isActive
        createdAt
        updatedAt
      }
    }
  }
`;

export const ENABLE_AGENT_MUTATION = /* GraphQL */ `
  mutation EnableAgent($id: String!) {
    enableAgent(id: $id) {
      ${OPERATION_ERROR_FIELDS}
      agent {
        id
        name
        isActive
        updatedAt
      }
    }
  }
`;

export const DISABLE_AGENT_MUTATION = /* GraphQL */ `
  mutation DisableAgent($id: String!) {
    disableAgent(id: $id) {
      ${OPERATION_ERROR_FIELDS}
      agent {
        id
        name
        isActive
        updatedAt
      }
    }
  }
`;

export const CREATE_WORKFLOW_MUTATION = /* GraphQL */ `
  mutation CreateWorkflow($input: CreateWorkflowInput!) {
    createWorkflow(input: $input) {
      ${OPERATION_ERROR_FIELDS}
      workflow {
        id
        name
        description
        status
        steps {
          stepId
          name
          agentId
          requiredCapabilities
          dependencies {
            dependsOnStepId
          }
          timeoutSeconds
        }
        limits {
          maxSteps
          maxConcurrency
        }
        createdAt
        updatedAt
      }
    }
  }
`;

export const UPDATE_WORKFLOW_MUTATION = /* GraphQL */ `
  mutation UpdateWorkflow($id: String!, $input: UpdateWorkflowInput!) {
    updateWorkflow(id: $id, input: $input) {
      ${OPERATION_ERROR_FIELDS}
      workflow {
        id
        name
        description
        status
        updatedAt
      }
    }
  }
`;

export const START_WORKFLOW_MUTATION = /* GraphQL */ `
  mutation StartWorkflow($input: StartWorkflowInput!) {
    startWorkflow(input: $input) {
      ${OPERATION_ERROR_FIELDS}
      task {
        id
        title
        status
        priority
        createdAt
      }
      executionPlan {
        planId
        taskId
        correlationId
        workflowId
        orderedStepIds
        totalSteps
        maxConcurrency
      }
    }
  }
`;

export const CANCEL_TASK_MUTATION = /* GraphQL */ `
  mutation CancelTask($id: String!) {
    cancelTask(id: $id) {
      ${OPERATION_ERROR_FIELDS}
      task {
        id
        status
        completedAt
      }
    }
  }
`;

export const SUBMIT_FINDING_MUTATION = /* GraphQL */ `
  mutation SubmitFinding($input: SubmitFindingInput!) {
    submitFinding(input: $input) {
      ${OPERATION_ERROR_FIELDS}
      finding {
        findingId
        taskId
        executionId
        agentId
        correlationId
        conclusion
        revisionNumber
        createdAt
      }
    }
  }
`;

export const REVIEW_FINDING_MUTATION = /* GraphQL */ `
  mutation ReviewFinding($input: ReviewFindingInput!) {
    reviewFinding(input: $input) {
      ${OPERATION_ERROR_FIELDS}
      review {
        reviewId
        findingId
        reviewerAgentId
        approved
        comments
        createdAt
        assessment {
          findingId
          status
          notes
        }
      }
    }
  }
`;

export const REQUEST_REVISION_MUTATION = /* GraphQL */ `
  mutation RequestRevision($input: RequestRevisionInput!) {
    requestRevision(input: $input) {
      ${OPERATION_ERROR_FIELDS}
      revisionRequest {
        revisionId
        findingId
        taskId
        targetAgentId
        requestedByAgentId
        attemptNumber
        reasons
        createdAt
      }
    }
  }
`;

// --- Subscriptions ---

export const TASK_UPDATES_SUBSCRIPTION = /* GraphQL */ `
  subscription TaskUpdates($taskId: String!) {
    taskUpdates(taskId: $taskId) {
      eventId
      eventType
      taskId
      correlationId
      timestamp
      source
      payload
    }
  }
`;

export const EXECUTION_UPDATES_SUBSCRIPTION = /* GraphQL */ `
  subscription ExecutionUpdates($executionId: String!) {
    executionUpdates(executionId: $executionId) {
      eventId
      eventType
      taskId
      executionId
      correlationId
      timestamp
      source
      payload
    }
  }
`;

export const WORKFLOW_UPDATES_SUBSCRIPTION = /* GraphQL */ `
  subscription WorkflowUpdates($workflowId: String!) {
    workflowUpdates(workflowId: $workflowId) {
      eventId
      eventType
      workflowId
      taskId
      correlationId
      timestamp
      source
      payload
    }
  }
`;

export const COLLABORATION_UPDATES_SUBSCRIPTION = /* GraphQL */ `
  subscription CollaborationUpdates($taskId: String!) {
    collaborationUpdates(taskId: $taskId) {
      eventId
      eventType
      taskId
      executionId
      correlationId
      timestamp
      source
      payload
    }
  }
`;

// ============================================================================
// Typed API Functions
// ============================================================================

export const neurogridApi = {
  async getSystemHealth(): Promise<HealthStatus> {
    const res = await executeGraphQL<{ systemHealth: HealthStatus }>(
      SYSTEM_HEALTH_QUERY
    );
    return res.systemHealth;
  },

  async listAgents(
    activeOnly = false,
    pagination?: PaginationInput
  ): Promise<PaginatedAgents> {
    const res = await executeGraphQL<{ agents: PaginatedAgents }>(
      LIST_AGENTS_QUERY,
      { activeOnly, pagination }
    );
    return res.agents;
  },

  async getAgent(id: string): Promise<Agent | null> {
    const res = await executeGraphQL<{ agent: Agent | null }>(GET_AGENT_QUERY, {
      id,
    });
    return res.agent;
  },

  async createAgent(input: CreateAgentInput): Promise<OperationResult> {
    const res = await executeGraphQL<{ createAgent: OperationResult }>(
      CREATE_AGENT_MUTATION,
      { input }
    );
    return res.createAgent;
  },

  async updateAgent(
    id: string,
    input: UpdateAgentInput
  ): Promise<OperationResult> {
    const res = await executeGraphQL<{ updateAgent: OperationResult }>(
      UPDATE_AGENT_MUTATION,
      { id, input }
    );
    return res.updateAgent;
  },

  async enableAgent(id: string): Promise<OperationResult> {
    const res = await executeGraphQL<{ enableAgent: OperationResult }>(
      ENABLE_AGENT_MUTATION,
      { id }
    );
    return res.enableAgent;
  },

  async disableAgent(id: string): Promise<OperationResult> {
    const res = await executeGraphQL<{ disableAgent: OperationResult }>(
      DISABLE_AGENT_MUTATION,
      { id }
    );
    return res.disableAgent;
  },

  async listWorkflows(
    status?: string | null,
    pagination?: PaginationInput
  ): Promise<PaginatedWorkflows> {
    const res = await executeGraphQL<{ workflows: PaginatedWorkflows }>(
      LIST_WORKFLOWS_QUERY,
      { status: status || null, pagination }
    );
    return res.workflows;
  },

  async getWorkflow(id: string): Promise<Workflow | null> {
    const res = await executeGraphQL<{ workflow: Workflow | null }>(
      GET_WORKFLOW_QUERY,
      { id }
    );
    return res.workflow;
  },

  async validateWorkflow(
    input: WorkflowDefinitionInput
  ): Promise<WorkflowValidationResult> {
    const res = await executeGraphQL<{
      validateWorkflow: WorkflowValidationResult;
    }>(VALIDATE_WORKFLOW_QUERY, { input });
    return res.validateWorkflow;
  },

  async createWorkflow(input: CreateWorkflowInput): Promise<OperationResult> {
    const res = await executeGraphQL<{ createWorkflow: OperationResult }>(
      CREATE_WORKFLOW_MUTATION,
      { input }
    );
    return res.createWorkflow;
  },

  async updateWorkflow(
    id: string,
    input: UpdateWorkflowInput
  ): Promise<OperationResult> {
    const res = await executeGraphQL<{ updateWorkflow: OperationResult }>(
      UPDATE_WORKFLOW_MUTATION,
      { id, input }
    );
    return res.updateWorkflow;
  },

  async startWorkflow(input: StartWorkflowInput): Promise<OperationResult> {
    const res = await executeGraphQL<{ startWorkflow: OperationResult }>(
      START_WORKFLOW_MUTATION,
      { input }
    );
    return res.startWorkflow;
  },

  async listTasks(
    status?: string | null,
    pagination?: PaginationInput
  ): Promise<PaginatedTasks> {
    const res = await executeGraphQL<{ tasks: PaginatedTasks }>(
      LIST_TASKS_QUERY,
      { status: status || null, pagination }
    );
    return res.tasks;
  },

  async getTask(id: string): Promise<Task | null> {
    const res = await executeGraphQL<{ task: Task | null }>(GET_TASK_QUERY, {
      id,
    });
    return res.task;
  },

  async cancelTask(id: string): Promise<OperationResult> {
    const res = await executeGraphQL<{ cancelTask: OperationResult }>(
      CANCEL_TASK_MUTATION,
      { id }
    );
    return res.cancelTask;
  },

  async listTaskExecutions(
    taskId: string,
    pagination?: PaginationInput
  ): Promise<PaginatedExecutions> {
    const res = await executeGraphQL<{ taskExecutions: PaginatedExecutions }>(
      TASK_EXECUTIONS_QUERY,
      { taskId, pagination }
    );
    return res.taskExecutions;
  },

  async getExecution(id: string): Promise<AgentExecution | null> {
    const res = await executeGraphQL<{ execution: AgentExecution | null }>(
      GET_EXECUTION_QUERY,
      { id }
    );
    return res.execution;
  },

  async getExecutionFindings(executionId: string): Promise<AgentFinding[]> {
    const res = await executeGraphQL<{ executionFindings: AgentFinding[] }>(
      EXECUTION_FINDINGS_QUERY,
      { executionId }
    );
    return res.executionFindings;
  },

  async getExecutionReviews(executionId: string): Promise<AgentReview[]> {
    const res = await executeGraphQL<{ executionReviews: AgentReview[] }>(
      EXECUTION_REVIEWS_QUERY,
      { executionId }
    );
    return res.executionReviews;
  },

  async getCollaborationSummary(
    taskId: string
  ): Promise<CollaborationSummary | null> {
    const res = await executeGraphQL<{
      collaborationSummary: CollaborationSummary | null;
    }>(COLLABORATION_SUMMARY_QUERY, { taskId });
    return res.collaborationSummary;
  },

  async submitFinding(input: SubmitFindingInput): Promise<OperationResult> {
    const res = await executeGraphQL<{ submitFinding: OperationResult }>(
      SUBMIT_FINDING_MUTATION,
      { input }
    );
    return res.submitFinding;
  },

  async reviewFinding(input: ReviewFindingInput): Promise<OperationResult> {
    const res = await executeGraphQL<{ reviewFinding: OperationResult }>(
      REVIEW_FINDING_MUTATION,
      { input }
    );
    return res.reviewFinding;
  },

  async requestRevision(input: RequestRevisionInput): Promise<OperationResult> {
    const res = await executeGraphQL<{ requestRevision: OperationResult }>(
      REQUEST_REVISION_MUTATION,
      { input }
    );
    return res.requestRevision;
  },

  subscribeTaskUpdates(
    taskId: string,
    handlers: SubscriptionHandlers<{ taskUpdates: TaskUpdateEvent }>
  ): () => void {
    return subscribeGraphQL(TASK_UPDATES_SUBSCRIPTION, { taskId }, handlers);
  },

  subscribeExecutionUpdates(
    executionId: string,
    handlers: SubscriptionHandlers<{ executionUpdates: ExecutionUpdateEvent }>
  ): () => void {
    return subscribeGraphQL(
      EXECUTION_UPDATES_SUBSCRIPTION,
      { executionId },
      handlers
    );
  },

  subscribeWorkflowUpdates(
    workflowId: string,
    handlers: SubscriptionHandlers<{ workflowUpdates: WorkflowUpdateEvent }>
  ): () => void {
    return subscribeGraphQL(
      WORKFLOW_UPDATES_SUBSCRIPTION,
      { workflowId },
      handlers
    );
  },

  subscribeCollaborationUpdates(
    taskId: string,
    handlers: SubscriptionHandlers<{
      collaborationUpdates: CollaborationUpdateEvent;
    }>
  ): () => void {
    return subscribeGraphQL(
      COLLABORATION_UPDATES_SUBSCRIPTION,
      { taskId },
      handlers
    );
  },
};

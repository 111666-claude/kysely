import type { RootOperationNode } from '../../operation-node/root-operation-node.js'
import type { ReturningNode } from '../../operation-node/returning-node.js'
import type { OutputNode } from '../../operation-node/output-node.js'
import type { MergeQueryNode } from '../../operation-node/merge-query-node.js'
import type { JSONOperatorChainNode } from '../../operation-node/json-operator-chain-node.js'
import type { JSONPathNode } from '../../operation-node/json-path-node.js'
import type { RawNode } from '../../operation-node/raw-node.js'
import { OperationNodeTransformer } from '../../operation-node/operation-node-transformer.js'
import type { QueryId } from '../../util/query-id.js'
import { randomString } from '../../util/random-string.js'
import { freeze } from '../../util/object-utils.js'
import {
  createFeatureNotSupportedError,
  type CompilationFeatureCode,
} from './feature-not-supported-error.js'
import {
  CAPABILITY_PROTOCOL_VERSION,
  negotiateCapabilityProtocol,
  type DialectCapabilityProfile,
} from './dialect-capabilities.js'
import {
  CapabilityLoweringTransformer,
  type LoweringId,
} from './lowering-transformer.js'
import type { CapabilityDegradationEvent } from './compiler-migration.js'

/**
 * Logical feature families the planner detects in a query tree.
 */
export type PlannedFeatureKind =
  | 'returning'
  | 'output'
  | 'merge'
  | 'json-operators'
  | 'json-path'
  | 'raw'
  | 'capability-protocol'

/**
 * The strategy the plan resolves for a detected feature.
 */
export type FeatureStrategy =
  | 'native'
  | 'returning-to-output'
  | 'json-operator-to-json-extract'
  | 'passthrough'
  | 'rejected'

/**
 * One resolved feature decision in a {@link CompilationPlan}.
 */
export interface PlannedFeature {
  readonly kind: PlannedFeatureKind
  readonly strategy: FeatureStrategy
  readonly occurrences: number
  readonly code?: CompilationFeatureCode
  readonly message?: string
}

/**
 * A tree rewrite the plan requires before the single-pass compile.
 */
export interface PlannedRewrite {
  readonly id: LoweringId
  readonly description: string
}

/**
 * The complete, dialect-specific compilation plan for one query.
 *
 * The plan is built and fully validated before SQL generation starts. It
 * records every detected feature and the strategy chosen for it, any tree
 * lowerings, and the node tree the compiler should visit. SQL and parameters
 * are then produced together by the wrapped compiler's single visitor pass,
 * so the parameter array always matches placeholder order even when a
 * fallback rewrite moves parameter-bearing fragments between clauses.
 */
export interface CompilationPlan {
  readonly planId: string
  readonly protocolVersion: number
  readonly dialect: string
  /**
   * `planned` for a normal capability plan, `degraded-legacy` when an
   * unknown capability protocol version forced the query onto the legacy
   * compiler path.
   */
  readonly status: 'planned' | 'degraded-legacy'
  readonly capabilities: DialectCapabilityProfile
  readonly features: ReadonlyArray<PlannedFeature>
  readonly rewrites: ReadonlyArray<PlannedRewrite>
  /**
   * Whether {@link node} is a lowered copy different from the input tree.
   */
  readonly lowered: boolean
  /**
   * The root node to hand to the single-pass query compiler: the lowered
   * tree when rewrites were planned, otherwise the original tree.
   */
  readonly node: RootOperationNode
  /**
   * Always `placeholder-emission`: parameters are collected in the order the
   * final SQL emits placeholders. There is no separate parameter pass that
   * could disagree with a feature fallback.
   */
  readonly parameterOrdering: 'placeholder-emission'
  /**
   * Present when the plan represents an explicit version degradation.
   */
  readonly degradation?: CapabilityDegradationEvent
  readonly createdAt: number
}

export interface PlanCompilationOptions {
  readonly planId?: string
  readonly now?: number
  /**
   * When false, the planner records rewrites but does not apply them. Useful
   * for tooling that only wants the decision report. Defaults to true.
   */
  readonly applyLowerings?: boolean
}

interface FeatureCounts {
  returning: number
  output: number
  merge: number
  jsonOperatorChain: number
  jsonPath: number
  raw: number
}

interface FeatureBlocker {
  readonly code: CompilationFeatureCode
  readonly feature: string
  readonly reason: string
}

/**
 * Detects the feature nodes relevant to capability planning.
 *
 * It is a transformer so it walks the whole tree (including nested subqueries
 * and raw-adjacent expressions) using Kysely's canonical traversal, while
 * counting occurrences of each feature kind.
 */
class FeatureDetectionTransformer extends OperationNodeTransformer {
  readonly #counts: FeatureCounts = {
    returning: 0,
    output: 0,
    merge: 0,
    jsonOperatorChain: 0,
    jsonPath: 0,
    raw: 0,
  }

  detect(node: RootOperationNode): FeatureCounts {
    this.transformNode(node)
    return { ...this.#counts }
  }

  protected override transformReturning(
    node: ReturningNode,
    queryId?: QueryId,
  ): ReturningNode {
    this.#counts.returning += 1
    return super.transformReturning(node, queryId)
  }

  protected override transformOutput(
    node: OutputNode,
    queryId?: QueryId,
  ): OutputNode {
    this.#counts.output += 1
    return super.transformOutput(node, queryId)
  }

  protected override transformMergeQuery(
    node: MergeQueryNode,
    queryId?: QueryId,
  ): MergeQueryNode {
    this.#counts.merge += 1
    return super.transformMergeQuery(node, queryId)
  }

  protected override transformJSONOperatorChain(
    node: JSONOperatorChainNode,
    queryId?: QueryId,
  ): JSONOperatorChainNode {
    this.#counts.jsonOperatorChain += 1
    return super.transformJSONOperatorChain(node, queryId)
  }

  protected override transformJSONPath(
    node: JSONPathNode,
    queryId?: QueryId,
  ): JSONPathNode {
    this.#counts.jsonPath += 1
    return super.transformJSONPath(node, queryId)
  }

  protected override transformRaw(node: RawNode, queryId?: QueryId): RawNode {
    this.#counts.raw += 1
    return super.transformRaw(node, queryId)
  }
}

/**
 * Builds the complete compilation plan for `node` against `capabilities`.
 *
 * Throws {@link KyselyFeatureNotSupportedError} (with a stable `code`) when
 * a detected feature has no equivalent safe lowering for the profile. The
 * error is raised before any SQL is compiled, so no half SQL is produced.
 */
export function planCompilation(
  node: RootOperationNode,
  capabilities: DialectCapabilityProfile,
  options: PlanCompilationOptions = {},
): CompilationPlan {
  const negotiation = negotiateCapabilityProtocol(capabilities)

  if (!negotiation.supported) {
    throw createFeatureNotSupportedError(
      'CAPABILITY_PROTOCOL_VERSION_UNKNOWN',
      'capability-protocol',
      capabilities.dialect,
      `profile protocolVersion ${capabilities.protocolVersion} is unknown ` +
        `(supported: ${CAPABILITY_PROTOCOL_VERSION})`,
      {
        requestedVersion: capabilities.protocolVersion,
        supportedVersion: CAPABILITY_PROTOCOL_VERSION,
      },
    )
  }

  const counts = new FeatureDetectionTransformer().detect(node)
  const features: PlannedFeature[] = []
  const rewrites: PlannedRewrite[] = []
  const blockers: FeatureBlocker[] = []

  if (counts.returning > 0) {
    if (capabilities.returning === 'native') {
      features.push({
        kind: 'returning',
        strategy: 'native',
        occurrences: counts.returning,
        message: 'The dialect emits the RETURNING clause natively.',
      })
    } else if (capabilities.returning === 'output-lowering') {
      features.push({
        kind: 'returning',
        strategy: 'returning-to-output',
        occurrences: counts.returning,
        message:
          'RETURNING is lowered to the OUTPUT clause with inserted/deleted pseudo-tables.',
      })
      rewrites.push({
        id: 'returning-to-output',
        description:
          'Move ReturningNode selections into OutputNode and qualify bare columns with the DML pseudo-table.',
      })
    } else {
      features.push({
        kind: 'returning',
        strategy: 'rejected',
        occurrences: counts.returning,
        code: 'RETURNING_NOT_SUPPORTED',
      })
      blockers.push({
        code: 'RETURNING_NOT_SUPPORTED',
        feature: 'returning',
        reason: `dialect "${capabilities.dialect}" supports neither returning nor an output equivalent`,
      })
    }
  }

  if (counts.output > 0) {
    features.push({
      kind: 'output',
      strategy: 'native',
      occurrences: counts.output,
      message: 'The query already uses the dialect-native OUTPUT clause.',
    })
  }

  if (counts.merge > 0) {
    if (capabilities.merge === 'native') {
      features.push({
        kind: 'merge',
        strategy: 'native',
        occurrences: counts.merge,
        message: 'The dialect supports MERGE natively.',
      })
    } else {
      features.push({
        kind: 'merge',
        strategy: 'rejected',
        occurrences: counts.merge,
        code: 'MERGE_NOT_SUPPORTED',
      })
      blockers.push({
        code: 'MERGE_NOT_SUPPORTED',
        feature: 'merge',
        reason: `dialect "${capabilities.dialect}" does not support MERGE and a multi-action merge cannot be safely lowered to ordinary DML`,
      })
    }
  }

  if (counts.jsonOperatorChain > 0) {
    if (capabilities.jsonOperators === 'native') {
      features.push({
        kind: 'json-operators',
        strategy: 'native',
        occurrences: counts.jsonOperatorChain,
        message: 'The dialect emits JSON arrow operators natively.',
      })
    } else if (capabilities.jsonOperatorFallback === 'json-extract') {
      features.push({
        kind: 'json-operators',
        strategy: 'json-operator-to-json-extract',
        occurrences: counts.jsonOperatorChain,
        message:
          'JSON arrow chains are lowered to json_extract(...) path calls.',
      })
      rewrites.push({
        id: 'json-operator-to-json-extract',
        description:
          'Convert JSONOperatorChainNode traversals into json_extract(reference, "$.path") function calls.',
      })
    } else {
      features.push({
        kind: 'json-operators',
        strategy: 'rejected',
        occurrences: counts.jsonOperatorChain,
        code: 'JSON_OPERATOR_NOT_SUPPORTED',
      })
      blockers.push({
        code: 'JSON_OPERATOR_NOT_SUPPORTED',
        feature: 'json-operators',
        reason: `dialect "${capabilities.dialect}" cannot emit JSON arrow chains and no safe function lowering is configured`,
      })
    }
  }

  if (counts.jsonPath > 0) {
    features.push({
      kind: 'json-path',
      strategy: 'native',
      occurrences: counts.jsonPath,
      message: `JSON path dialect: ${capabilities.jsonPath}`,
    })
  }

  if (counts.raw > 0) {
    features.push({
      kind: 'raw',
      strategy: 'passthrough',
      occurrences: counts.raw,
      message:
        'Raw SQL fragments are user-provided and passed through unchanged.',
    })
  }

  if (blockers.length > 0) {
    const first = blockers[0]

    throw createFeatureNotSupportedError(
      first.code,
      first.feature,
      capabilities.dialect,
      first.reason,
      { blockers, counts },
    )
  }

  const loweringIds = new Set<LoweringId>(rewrites.map((rewrite) => rewrite.id))
  const applyLowerings = options.applyLowerings !== false

  let nodeToCompile: RootOperationNode = node
  let lowered = false

  if (applyLowerings && loweringIds.size > 0) {
    nodeToCompile = new CapabilityLoweringTransformer({
      lowerings: loweringIds,
      capabilities,
    }).transformNode(node)
    lowered = true
  }

  return freeze({
    planId: options.planId ?? `plan_${randomString(10)}`,
    protocolVersion: capabilities.protocolVersion,
    dialect: capabilities.dialect,
    status: 'planned' as const,
    capabilities,
    features: freeze(features),
    rewrites: freeze(rewrites),
    lowered,
    node: nodeToCompile,
    parameterOrdering: 'placeholder-emission' as const,
    createdAt: options.now ?? Date.now(),
  })
}

/**
 * Creates a plan representing an explicit degradation to the legacy compiler
 * path due to an unknown capability protocol version.
 *
 * No rewrites are applied: the original tree is compiled by the legacy
 * compiler exactly as the pre-migration behaviour.
 */
export function createDegradedLegacyPlan(
  node: RootOperationNode,
  capabilities: DialectCapabilityProfile,
  degradation: CapabilityDegradationEvent,
  now: number = Date.now(),
): CompilationPlan {
  return freeze({
    planId: `plan_${randomString(10)}`,
    protocolVersion: capabilities.protocolVersion,
    dialect: capabilities.dialect,
    status: 'degraded-legacy' as const,
    capabilities,
    features: freeze([
      {
        kind: 'capability-protocol',
        strategy: 'passthrough',
        occurrences: 1,
        code: 'CAPABILITY_PROTOCOL_VERSION_UNKNOWN',
        message:
          'Unknown capability protocol version; the query is served by the legacy compiler path.',
      },
    ]),
    rewrites: freeze([]),
    lowered: false,
    node,
    parameterOrdering: 'placeholder-emission' as const,
    degradation,
    createdAt: now,
  })
}

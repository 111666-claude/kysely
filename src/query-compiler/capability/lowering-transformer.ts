import { AliasNode } from '../../operation-node/alias-node.js'
import { ColumnNode } from '../../operation-node/column-node.js'
import type { DeleteQueryNode } from '../../operation-node/delete-query-node.js'
import { FunctionNode } from '../../operation-node/function-node.js'
import type { InsertQueryNode } from '../../operation-node/insert-query-node.js'
import { JSONOperatorChainNode } from '../../operation-node/json-operator-chain-node.js'
import type { JSONReferenceNode } from '../../operation-node/json-reference-node.js'
import type { MergeQueryNode } from '../../operation-node/merge-query-node.js'
import type { OperationNode } from '../../operation-node/operation-node.js'
import { OperationNodeTransformer } from '../../operation-node/operation-node-transformer.js'
import { OutputNode } from '../../operation-node/output-node.js'
import { ReferenceNode } from '../../operation-node/reference-node.js'
import type { ReturningNode } from '../../operation-node/returning-node.js'
import { SelectAllNode } from '../../operation-node/select-all-node.js'
import { SelectionNode } from '../../operation-node/selection-node.js'
import { TableNode } from '../../operation-node/table-node.js'
import type { UpdateQueryNode } from '../../operation-node/update-query-node.js'
import { ValueNode } from '../../operation-node/value-node.js'
import { freeze } from '../../util/object-utils.js'
import type { QueryId } from '../../util/query-id.js'
import type { DialectCapabilityProfile } from './dialect-capabilities.js'

/**
 * Identifiers of the tree rewrites a {@link CompilationPlan} may ask the
 * {@link CapabilityLoweringTransformer} to apply.
 */
export type LoweringId = 'returning-to-output' | 'json-operator-to-json-extract'

export interface LoweringOptions {
  readonly lowerings: ReadonlySet<LoweringId>
  readonly capabilities: DialectCapabilityProfile
}

/**
 * Applies the capability-driven lowerings decided by the planner to an
 * operation node tree.
 *
 * The transformer never mutates its input: `OperationNodeTransformer` produces
 * a deep copy, and the original tree remains available for the legacy path
 * and for rollback.
 */
export class CapabilityLoweringTransformer extends OperationNodeTransformer {
  readonly #lowerings: ReadonlySet<LoweringId>

  constructor(options: LoweringOptions) {
    super()
    this.#lowerings = options.lowerings
  }

  protected override transformInsertQuery(
    node: InsertQueryNode,
    queryId?: QueryId,
  ): InsertQueryNode {
    const transformed = super.transformInsertQuery(node, queryId)

    if (this.#lowerings.has('returning-to-output')) {
      return moveReturningToOutput(transformed, 'inserted')
    }

    return transformed
  }

  protected override transformUpdateQuery(
    node: UpdateQueryNode,
    queryId?: QueryId,
  ): UpdateQueryNode {
    const transformed = super.transformUpdateQuery(node, queryId)

    if (this.#lowerings.has('returning-to-output')) {
      return moveReturningToOutput(transformed, 'inserted')
    }

    return transformed
  }

  protected override transformDeleteQuery(
    node: DeleteQueryNode,
    queryId?: QueryId,
  ): DeleteQueryNode {
    const transformed = super.transformDeleteQuery(node, queryId)

    if (this.#lowerings.has('returning-to-output')) {
      return moveReturningToOutput(transformed, 'deleted')
    }

    return transformed
  }

  protected override transformMergeQuery(
    node: MergeQueryNode,
    queryId?: QueryId,
  ): MergeQueryNode {
    const transformed = super.transformMergeQuery(node, queryId)

    if (this.#lowerings.has('returning-to-output')) {
      // A merge can insert, update or delete depending on the matched action,
      // so there is no single pseudo-table to qualify bare columns with.
      return moveReturningToOutput(transformed, undefined)
    }

    return transformed
  }

  protected override transformJSONReference(
    node: JSONReferenceNode,
    queryId?: QueryId,
  ): JSONReferenceNode {
    if (
      this.#lowerings.has('json-operator-to-json-extract') &&
      JSONOperatorChainNode.is(node.traversal)
    ) {
      // Cross-kind replacement is intentional: a JSON reference with an
      // arrow chain becomes a function call. The compiler dispatches on the
      // `kind` discriminant, so returning a FunctionNode here is safe even
      // though the transformer's static signature names JSONReferenceNode.
      const path = buildJsonPathFromOperatorChain(node.traversal)
      const reference = this.transformNode(node.reference, queryId)
      const functionNode = FunctionNode.create('json_extract', [
        reference,
        ValueNode.createImmediate(path),
      ])

      return functionNode as unknown as JSONReferenceNode
    }

    return super.transformJSONReference(node, queryId)
  }
}

interface DmlNodeWithReturning {
  readonly returning?: ReturningNode
  readonly output?: OutputNode
}

function moveReturningToOutput<T extends DmlNodeWithReturning>(
  node: T,
  pseudoTable: string | undefined,
): T {
  if (!node.returning || node.output) {
    return node
  }

  const selections = pseudoTable
    ? qualifyReturningSelections(node.returning.selections, pseudoTable)
    : node.returning.selections

  return freeze({
    ...node,
    returning: undefined,
    output: OutputNode.create(selections),
  }) as T
}

/**
 * Rewrites bare column references and `select *` selections inside a
 * `returning` clause so they reference the `inserted`/`deleted` pseudo-table
 * required by SQL Server's `output` clause. Expressions and aliased values
 * are left untouched (their parameters simply move with the clause).
 */
function qualifyReturningSelections(
  selections: ReadonlyArray<SelectionNode>,
  pseudoTable: string,
): ReadonlyArray<SelectionNode> {
  const pseudo = TableNode.create(pseudoTable)

  return selections.map((selection) =>
    SelectionNode.create(qualifySelectionChild(selection.selection, pseudo)),
  )
}

function qualifySelectionChild(
  node: SelectionNode['selection'],
  pseudo: TableNode,
): SelectionNode['selection'] {
  if (ReferenceNode.is(node)) {
    if (!node.table) {
      if (SelectAllNode.is(node.column)) {
        return ReferenceNode.createSelectAll(pseudo)
      }

      if (ColumnNode.is(node.column)) {
        return ReferenceNode.create(node.column, pseudo)
      }
    }

    return node
  }

  if (SelectAllNode.is(node)) {
    return ReferenceNode.createSelectAll(pseudo)
  }

  if (AliasNode.is(node)) {
    return AliasNode.create(qualifyAnyReference(node.node, pseudo), node.alias)
  }

  return node
}

function qualifyAnyReference(
  node: OperationNode,
  pseudo: TableNode,
): OperationNode {
  if (ReferenceNode.is(node) && !node.table && ColumnNode.is(node.column)) {
    return ReferenceNode.create(node.column, pseudo)
  }

  if (AliasNode.is(node)) {
    return AliasNode.create(qualifyAnyReference(node.node, pseudo), node.alias)
  }

  return node
}

/**
 * Builds a JSON path literal (`$."a"[0]."b"`) from a PostgreSQL-style arrow
 * operator chain whose legs are immediate literals.
 */
export function buildJsonPathFromOperatorChain(
  chain: JSONOperatorChainNode,
): string {
  let path = '$'

  for (const valueNode of chain.values) {
    const value = valueNode.value

    if (typeof value === 'number') {
      path += `[${value}]`
    } else if (typeof value === 'string') {
      if (/^-?\d+$/.test(value)) {
        path += `[${value}]`
      } else {
        path += `."${value.replace(/"/g, '\\"')}"`
      }
    } else {
      path += `."${String(value)}"`
    }
  }

  return path
}

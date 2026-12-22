/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.spark.sql.catalyst.expressions

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.types.{DataType, Metadata, MetadataBuilder, StringType}

/**
 * A physical-planning marker expression that materializes an Omni StringView column back to Omni
 * VARCHAR. It deliberately does not reuse Spark's generic Cast(StringType -> StringType), because
 * the Omni StringView switch maps ordinary Spark StringType to StringView globally.
 */
case class StringViewToOmniVarcharCast(child: Expression) extends UnaryExpression {
  override def dataType: DataType = StringType

  override def nullable: Boolean = child.nullable

  override def prettyName: String = "string_view_to_omni_varchar_cast"

  // This marker is natively materialized by Omni.  It must nevertheless be
  // executable by Spark when Project validation deliberately falls back at a
  // StringView/VARCHAR boundary; otherwise the fallback plan is rejected
  // because Unevaluable expressions cannot run in a vanilla ProjectExec.
  override def eval(input: InternalRow): Any = child.eval(input)

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    child.genCode(ctx)

  override protected def withNewChildInternal(newChild: Expression): StringViewToOmniVarcharCast =
    copy(child = newChild)
}

/**
 * A physical-planning marker wrapping a string [[Literal]] that must be emitted as an Omni StringView
 * literal (substrait variation 21) instead of the default VARCHAR. Inserted by StringViewFallbackRule
 * for a literal compared (EQ/NEQ) with a StringView column, so native resolves the {SV,SV} comparison
 * (native has no {SV,VARCHAR} comparison overload). The Catalyst dataType stays StringType.
 */
case class StringViewLiteral(literal: Literal) extends UnaryExpression {
  override def child: Expression = literal
  override def dataType: DataType = StringType
  override def nullable: Boolean = literal.nullable
  override def prettyName: String = "string_view_literal"
  override def foldable: Boolean = literal.foldable
  override def eval(input: InternalRow): Any = literal.eval(input)
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    literal.genCode(ctx)
  override protected def withNewChildInternal(newChild: Expression): StringViewLiteral =
    copy(literal = newChild.asInstanceOf[Literal])
}

/** Explicit native VARCHAR-to-StringView producer used to align Union branches. */
case class OmniVarcharToStringViewCast(child: Expression) extends UnaryExpression {
  override def dataType: DataType = StringType
  override def nullable: Boolean = child.nullable
  override def prettyName: String = "omni_varchar_to_string_view_cast"
  override def eval(input: InternalRow): Any = child.eval(input)
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = child.genCode(ctx)
  override protected def withNewChildInternal(newChild: Expression): OmniVarcharToStringViewCast =
    copy(child = newChild)
}

object StringViewToOmniVarcharCast {
  // Attribute-metadata key marking a StringType column whose physical Omni type is StringView.
  // Absent or false means standard VARCHAR — the closed default. ConverterUtils.getTypeNode(attr)
  // reads this to emit substrait variation 21 (StringView) vs 0 (VARCHAR); the native parser
  // decodes the variation literally, with no config dependency. StringView is opt-in: only a data
  // source (switch on) or a whitelisted expression marks a column as StringView. The Catalyst type
  // stays StringType in both cases.
  val PHYSICAL_STRING_VIEW_METADATA_KEY = "org.apache.gluten.omni.physicalStringView"

  /** Mark `base` metadata as physical StringView (emits variation 21). */
  def stringViewMetadata(base: Metadata): Metadata =
    new MetadataBuilder().withMetadata(base).putBoolean(PHYSICAL_STRING_VIEW_METADATA_KEY, true).build()

  /** Force `base` metadata to physical VARCHAR (emits variation 0), clearing any StringView mark. */
  def varcharMetadata(base: Metadata): Metadata =
    new MetadataBuilder().withMetadata(base).putBoolean(PHYSICAL_STRING_VIEW_METADATA_KEY, false).build()

  /** True if `metadata` carries the physical-StringView marker (caller ensures StringType context). */
  def isPhysicalStringView(metadata: Metadata): Boolean =
    metadata.contains(PHYSICAL_STRING_VIEW_METADATA_KEY) &&
      metadata.getBoolean(PHYSICAL_STRING_VIEW_METADATA_KEY)

  /** True if `attr` is a StringType column whose physical Omni type is StringView. */
  def isPhysicalStringView(attr: Attribute): Boolean =
    attr.dataType == StringType && isPhysicalStringView(attr.metadata)

  /** Physical result inference. Only value inputs select an overload; predicates do not. */
  def producesStringView(expr: Expression, physical: Attribute => Boolean): Boolean = {
    def sv(e: Expression): Boolean = producesStringView(e, physical)
    def values(es: Seq[Expression]): Boolean =
      es.nonEmpty && es.forall(_.dataType == StringType) &&
        (es.exists(sv) || es.forall(_.isInstanceOf[Literal]))
    expr.dataType == StringType && (expr match {
      case a: Attribute => physical(a)
      case _: StringViewLiteral | _: OmniVarcharToStringViewCast => true
      case _: StringViewToOmniVarcharCast => false
      case a: Alias => sv(a.child)
      case s: Substring => sv(s.str)
      case u: Upper => sv(u.child)
      case l: Lower => sv(l.child)
      case t: StringTrim => t.trimStr.isEmpty && sv(t.srcStr)
      case t: StringTrimLeft => t.trimStr.isEmpty && sv(t.srcStr)
      case t: StringTrimRight => t.trimStr.isEmpty && sv(t.srcStr)
      case c: Concat => c.children.exists(sv)
      case i: If => values(Seq(i.trueValue, i.falseValue))
      case c: CaseWhen => values(c.branches.map(_._2) ++ c.elseValue.toSeq)
      case c: Coalesce => values(c.children)
      case _ => false
    })
  }

  def markStringViewValues(expr: Expression, physical: Attribute => Boolean): Expression = {
    def mark(e: Expression): Expression = e match {
      case l: Literal if l.dataType == StringType => StringViewLiteral(l)
      case other if other.dataType == StringType && !producesStringView(other, physical) =>
        OmniVarcharToStringViewCast(other)
      case other => other
    }
    if (!producesStringView(expr, physical)) return expr
    expr match {
      case i: If => i.copy(trueValue = mark(i.trueValue), falseValue = mark(i.falseValue))
      case c: CaseWhen => c.copy(
        branches = c.branches.map { case (condition, value) => condition -> mark(value) },
        elseValue = Some(mark(c.elseValue.getOrElse(Literal(null, StringType)))))
      case c: Coalesce => c.copy(children = c.children.map(mark))
      case other => other
    }
  }
}

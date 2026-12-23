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
package org.apache.gluten.extension

import org.apache.gluten.config.GlutenConfig

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.parser.ParserInterface

import java.lang.ref.WeakReference
import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}

/**
 * The SQL text is only available at the parse phase; by the time the optimizer runs it is already
 * lost. On parsePlan this wrapper does, mirroring OmniMVExtensionSqlParser#parsePlan:
 *  - `spark.gluten.sql.log.enable` (default false): log the SQL text, so production can verify
 *    from the driver log that queries reach this parser and inspect what was submitted;
 *  - `spark.gluten.sql.ui.planJobDescription`: set the SQL text as the Spark job description.
 *    SQLExecution.start reads the thread-local `spark.job.description` before the query runs,
 *    so both the SQL page and the Jobs page show the SQL of the current query.
 */
object DisplaySqlInfoInUIParser extends Logging {

  // SessionCatalog#fromCatalogTable re-parses the stored view text through this same
  // sessionState.sqlParser when a query references a view (e.g. a CTAS over a temp view).
  // That nested parse happens during analysis, before SQLExecution captures the thread-local
  // job description, so letting it set the description would overwrite the outer statement's
  // SQL text and the UI would show the view definition instead of the statement SQL.
  private def isViewTextReparse(): Boolean =
    Thread.currentThread().getStackTrace.exists(
      _.getClassName.startsWith("org.apache.spark.sql.catalyst.catalog.SessionCatalog"))

  // Replace only descriptions installed by this parser, preserving caller-supplied titles.
  private val lastDescription = new ThreadLocal[WeakReference[String]]

  def wrap(spark: SparkSession, delegate: ParserInterface): ParserInterface = {
    // Delegate through a dynamic proxy, as InjectorControl#wrapParser does: the method set of
    // ParserInterface differs across Spark versions (parseMultipartIdentifier since 3.3,
    // parseQuery since 3.5) and a statically compiled wrapper would fail on the others.
    Proxy
      .newProxyInstance(
        classOf[ParserInterface].getClassLoader,
        Array(classOf[ParserInterface]),
        new InvocationHandler {
          override def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef = {
            val isStatement = method.getName == "parsePlan" && args != null &&
              args.length == 1 && args(0) != null && !isViewTextReparse()
            if (isStatement && GlutenConfig.get.sqlLogEnabled) {
              logWarning(s"[gluten-sql] ${args(0)}")
            }
            val result = try {
              method.invoke(delegate, args: _*)
            } catch {
              case e: InvocationTargetException =>
                throw e.getCause
            }
            if (isStatement && GlutenConfig.get.uiPlanJobDescriptionEnabled) {
              val sc = spark.sparkContext
              val current = sc.getLocalProperty("spark.job.description")
              if (current == null || Option(lastDescription.get()).exists(_.get() eq current)) {
                val text = args(0).toString.take(GlutenConfig.get.uiPlanJobDescriptionMaxLength)
                sc.setJobDescription(text)
                lastDescription.set(new WeakReference(text))
              }
            }
            result
          }
        })
      .asInstanceOf[ParserInterface]
  }
}

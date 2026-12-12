/**
 * Copyright (C) 2026 Logic Squad
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
package net.joelinn.junit;

import org.junit.jupiter.api.extension.Extension;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestExecutionExceptionHandler;
import org.junit.jupiter.api.extension.TestTemplateInvocationContext;
import org.junit.jupiter.api.extension.TestTemplateInvocationContextProvider;
import org.opentest4j.TestAbortedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.platform.commons.support.AnnotationSupport.findAnnotation;

/**
 * Runs a {@link Retry} test until it passes, or until it has failed on its
 * last run. A failed run before the last one is reported as aborted, with the
 * failure as its cause, so only the last run can fail the build.
 *
 * <p>Jupiter asks for each run only once the one before it has finished, so
 * the stream of runs stops at the first that passes.</p>
 */
public class RetryExtension implements TestTemplateInvocationContextProvider {
    private static final Logger log = LoggerFactory.getLogger(RetryExtension.class);

    @Override
    public boolean supportsTestTemplate(ExtensionContext context) {
        return findAnnotation(context.getTestMethod(), Retry.class).isPresent();
    }

    @Override
    public Stream<TestTemplateInvocationContext> provideTestTemplateInvocationContexts(ExtensionContext context) {
        final int runs = findAnnotation(context.getTestMethod(), Retry.class).orElseThrow().value() + 1;
        final AtomicBoolean lastRunFailed = new AtomicBoolean(true);
        return IntStream.rangeClosed(1, runs)
                .takeWhile(run -> lastRunFailed.getAndSet(false))
                .mapToObj(run -> new Run(run, runs, lastRunFailed));
    }

    private static final class Run implements TestTemplateInvocationContext {
        private final int run;
        private final int runs;
        private final AtomicBoolean failed;

        private Run(int run, int runs, AtomicBoolean failed) {
            this.run = run;
            this.runs = runs;
            this.failed = failed;
        }

        @Override
        public String getDisplayName(int invocationIndex) {
            return "run " + run + " of at most " + runs;
        }

        @Override
        public List<Extension> getAdditionalExtensions() {
            return List.of((TestExecutionExceptionHandler) (context, throwable) -> {
                // A run that a failed assumption skips hasn't failed
                if (run == runs || throwable instanceof TestAbortedException) {
                    throw throwable;
                }
                log.warn("Test {} failed on run {} of {}. Retrying.", context.getRequiredTestMethod().getName(), run, runs, throwable);
                failed.set(true);
                throw new TestAbortedException("Failed on run " + run + " of " + runs + "; running it again", throwable);
            });
        }
    }
}

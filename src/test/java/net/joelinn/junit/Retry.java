package net.joelinn.junit;

import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a test that runs again, with its set-up and tear-down, if it fails:
 * up to {@link #value()} more times. Use it in place of {@code @Test}.
 *
 * @author Joe Linn
 * 2/19/2018
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
@TestTemplate
@ExtendWith(RetryExtension.class)
public @interface Retry {
    /**
     * @return how many times to run the test again after a failure
     */
    int value() default 1;
}

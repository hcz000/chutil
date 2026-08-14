package com.example.chutil.util;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 标记一个方法作为 channel worker 的单个任务处理方法。
 *
 * <p>注解处理器会生成带类型检查的配套启动类。被标记的方法必须使用
 * {@code Result method(Ctx context, Job job)} 形式。</p>
 */
@Documented
@Retention(RetentionPolicy.SOURCE)
@Target(ElementType.METHOD)
public @interface ChannelWorker {

    /** 为此方法生成的 worker 数量。 */
    int workers() default 1;

    /** 输入 channel 的可选说明名称。 */
    String input() default "";

    /** 输出 channel 的可选说明名称。 */
    String output() default "";
}

package cn.geekyspace.springreactive.reactor;

import reactor.core.Disposable;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.io.IOException;
import java.time.Duration;
import java.util.Scanner;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * <a href="https://projectreactor.io/docs/core/release/reference/coreFeatures/error-handling.html">错误处理</a>
 * <p>
 * onError 会终止当前上游。回退操作符可以接上备用序列，重试则重新订阅上游。
 * 直接运行 main，按文档顺序观察错误处理与各类终止信号。
 */
public class HandlingErrors {

    public static void main(String[] args) {
        lesson1Return();             // 一、用 onErrorReturn 发出固定回退值
        lesson2Complete();           // 二、用 onErrorComplete 将错误转为完成
        lesson3FallbackPublisher();  // 三、用 onErrorResume 切换到备用流
        lesson4FallbackValue();      // 四、根据异常构造回退值
        lesson5MapError();           // 五、用 onErrorMap 转换异常并保留原始原因
        lesson6ObserveError();       // 六、用 doOnError 记录错误
        lesson7Cleanup();            // 七、用 doFinally 和 using 清理资源
        lesson8TerminalError();      // 八、观察 onError 终止上游
        lesson9Retry();              // 九、对比重新订阅、退避和连续重试
        lesson10CheckedException();  // 十、在操作符内处理受检异常
    }

    private static void lesson1Return() {
        chapter("1. onErrorReturn 返回固定值");

        demo("追加固定回退值，再发出 onComplete");
        observe(divisions().onErrorReturn("除数不能为 0"));

        demo("按异常类型或条件选择是否回退");
        observe(divisions().onErrorReturn(ArithmeticException.class, "仅为算术错误回退"));
        observe(divisions().onErrorReturn(error -> "/ by zero".equals(error.getMessage()), "匹配除零错误消息"));
    }

    private static void lesson2Complete() {
        chapter("2. onErrorComplete 将错误转为正常完成");

        demo("将匹配的错误转为 onComplete，保留已发出的数据");
        observe(divisions().onErrorComplete(ArithmeticException.class));

        demo("异常类型不匹配时，下游仍收到 onError");
        observe(divisions().onErrorComplete(IllegalStateException.class));
    }

    private static void lesson3FallbackPublisher() {
        chapter("3. onErrorResume 切换到备用 Publisher");

        demo("在外层回退，出错后整批切换到备用流，同步示例中 key2 不会被请求");
        observe(Flux.just("key1", "timeout1", "key2")
                .flatMap(HandlingErrors::callExternalService)
                .onErrorResume(TimeoutException.class, error -> Mono.just("整批回退结果")));

        demo("在 flatMap 内回退，超时读缓存，未知键用默认值，其他键照常查询");
        observe(Flux.just("key1", "timeout1", "unknown", "key2", "broken")
                .flatMap(key -> callExternalService(key)
                        .onErrorResume(TimeoutException.class, error -> getFromCache(key))
                        .onErrorResume(UnknownKeyException.class, error -> Mono.just("默认值(" + key + ")"))));
    }

    private static void lesson4FallbackValue() {
        chapter("4. onErrorResume 根据异常生成回退值");

        // 把异常作为普通数据返回。订阅者收到 onNext，随后收到 onComplete。
        observe(Flux.just("key1", "timeout1")
                .flatMap(key -> callExternalService(key)
                        .map(value -> new LookupResult(key, value, null))
                        .onErrorResume(error -> Mono.just(new LookupResult(key, null, error)))));
    }

    private static void lesson5MapError() {
        chapter("5. onErrorMap 转换异常并保留 cause");

        observe(callExternalService("timeout1")
                .onErrorMap(TimeoutException.class, error -> new BusinessException("查询超时", error))
                .doOnError(BusinessException.class, error -> System.out.println("cause = " + error.getCause()))
                .flux());
    }

    private static void lesson6ObserveError() {
        chapter("6. doOnError 记录错误并继续传播");

        AtomicInteger failures = new AtomicInteger();
        observe(Flux.just("broken")
                .flatMap(key -> callExternalService(key)
                        .doOnError(error -> System.out.printf("请求 %s 失败，累计 %d 次%n", key, failures.incrementAndGet()))));
    }

    private static void lesson7Cleanup() {
        chapter("7. doFinally 和 using 清理资源");

        // 响应式 finally：doFinally()
        demo("观察完成、错误和取消三种终止信号");
        observe(Flux.just("foo", "bar")
                .doFinally(type -> System.out.println("doFinally = " + type))); // onComplete
        observe(divisions()
                .doFinally(type -> System.out.println("doFinally = " + type))); // onError
        observe(Flux.just("foo", "bar")
                .doFinally(type -> System.out.println("doFinally = " + type))   // onCancel
                .take(1)); // take(1) 向上游发送 cancel，向下游发送 onComplete。

        // 响应式 try-with-resource：using()
        demo("using 为每次订阅创建一个 Scanner，完成、错误或取消时都关闭它");
        Flux<Integer> numbers = scanNumbers("1 2");
        observe(numbers);
        observe(scanNumbers("1 ?"));
        observe(numbers.take(1));
    }

    private static void lesson8TerminalError() {
        chapter("8. onError 终止上游");

        observe(ticks()
                .doOnError(error -> System.out.println("上游 onError = " + error.getMessage()))
                .onErrorReturn("糟糕，计时已停止"));
    }

    private static void lesson9Retry() {
        chapter("9. retry 和 retryWhen 重新订阅上游");

        demo("retry(1) 允许一次重新订阅，第二次失败时传播异常");
        observe(ticks()
                .doOnSubscribe(subscription -> System.out.println("订阅计时器，从 tick 0 开始"))
                .retry(1)
                .elapsed()); // 每个元素带上与上一次发出之间的间隔，单位为毫秒。

        retryWithCompanion();
        retryWithBackoff();
        retryTransientErrors();
    }

    private static void retryWithCompanion() {
        Flux<String> alwaysFails = Flux.defer(() -> {
            System.out.println("订阅总是失败的数据源");
            return Flux.error(new IllegalStateException("服务不可用"));
        });

        demo("伴随流发值会触发重试，伴随流完成会让下游正常完成");
        observe(alwaysFails.retryWhen(Retry.from(companion -> companion.take(3))));

        demo("伴随流发出错误会终止重试，这里传播最后一次失败");
        observe(alwaysFails.retryWhen(Retry.from(companion -> companion.map(signal -> {
            if (signal.totalRetries() < 3) {
                return signal.totalRetries();
            }
            throw Exceptions.propagate(signal.failure());
        }))));
    }

    private static void retryWithBackoff() {
        demo("Retry.backoff 仅重试超时异常，并在退避前记录重试序号");
        AtomicInteger attempts = new AtomicInteger();
        observe(Flux.defer(() -> {
            int attempt = attempts.incrementAndGet();
            if (attempt <= 2) {
                return Flux.error(new TimeoutException("第 " + attempt + " 次请求超时"));
            }
            return Flux.just("第 " + attempt + " 次请求成功");
        }).retryWhen(Retry.backoff(2, Duration.ofMillis(30))
                .jitter(0) // 关闭抖动，两次退避分别等待 30 ms 和 60 ms。
                .filter(TimeoutException.class::isInstance)
                .doBeforeRetry(signal -> System.out.println("即将重试第 " + (signal.totalRetries() + 1) + " 次"))));
    }

    private static void retryTransientErrors() {
        demo("Retry.max(2) 按累计重试计数，第一轮恢复后的下一次失败会耗尽预算");
        observe(transientFailures().retryWhen(Retry.max(2)));

        demo("开启 transientErrors 后，每次收到 onNext 都会重置连续重试计数");
        observe(transientFailures().retryWhen(Retry.max(2)
                .transientErrors(true)
                .doBeforeRetry(signal -> System.out.printf("累计已重试 %d 次，本轮已连续重试 %d 次%n",
                        signal.totalRetries(), signal.totalRetriesInARow()))));
    }

    private static void lesson10CheckedException() {
        chapter("10. 在操作符中处理受检异常");

        demo("map 就地处理 IOException，发出回退值后继续处理下一个元素");
        observe(Flux.just(1, 4, 2).map(value -> {
            try {
                return convert(value);
            } catch (IOException error) {
                return "回退结果(" + value + ")";
            }
        }));

        demo("map 用 Exceptions.propagate 包装，处理时用 Exceptions.unwrap 获取原始异常");
        observe(Flux.range(1, 5).map(value -> {
            try {
                return convert(value);
            } catch (IOException error) {
                // ① propagate 先检查致命异常，再按需包装受检异常，RuntimeException 原样返回
                throw Exceptions.propagate(error);
            }
        }).doOnError(error -> {
            // ② unwrap 解开 Reactor 的异常包装，取回原始 IOException
            System.out.println("原始异常 = " + Exceptions.unwrap(error));
        }));

        demo("flatMap 可以返回 Mono.error，直接发送受检异常");
        observe(Flux.range(1, 5).flatMap(value -> {
            try {
                return Mono.just(convert(value));
            } catch (IOException error) {
                return Mono.error(error);
            }
        }));
    }

    // 除法操作符，模拟除零异常
    private static Flux<String> divisions() {
        return Flux.just(1, 2, 0, 4).map(value -> "100 / " + value + " = " + (100 / value));
    }

    private static Mono<String> callExternalService(String key) {
        // 用固定结果模拟外部服务，保证每次运行都能复现。
        System.out.println("请求外部服务 " + key);
        return switch (key) {
            case "timeout1" -> Mono.error(new TimeoutException(key));
            case "unknown" -> Mono.error(new UnknownKeyException(key));
            case "broken" -> Mono.error(new IllegalStateException("服务不可用"));
            default -> Mono.just("服务结果(" + key + ")");
        };
    }

    private static Mono<String> getFromCache(String key) {
        return Mono.just("缓存结果(" + key + ")");
    }

    private static Flux<Integer> scanNumbers(String input) {
        return Flux.using(
                // ① 资源工厂：订阅时创建资源（每个订阅者各自一份）
                () -> new Scanner(input),
                // ② 资源 → 流：用资源产生数据
                scanner -> Flux.generate(sink -> {
                    if (scanner.hasNext()) {
                        sink.next(Integer.parseInt(scanner.next()));   // 读到一个数字就发射
                    } else {
                        sink.complete();                               // 读完就结束
                    }
                }),
                // ③ 清理动作：完成、出错、取消三种情况都会执行
                scanner -> {
                    scanner.close();
                    System.out.println("Scanner 已关闭");
                });
    }

    private static Flux<String> ticks() {
        return Flux.interval(Duration.ofMillis(250)).map(input -> {
            if (input < 3) return "tick " + input;
            throw new IllegalStateException("tick " + input + " 出错");
        });
    }

    private static Flux<Integer> transientFailures() {
        // 同一次演示的各次重试共用游标，模拟源多次失败后恢复。
        AtomicInteger cursor = new AtomicInteger();
        return Flux.generate(sink -> {
            int value = cursor.getAndIncrement();
            if (value == 10) {
                sink.next(value);
                sink.complete();
            } else if (value % 3 == 0) {
                sink.next(value);
            } else {
                sink.error(new IllegalStateException("临时故障 " + value));
            }
        });
    }

    private static String convert(int value) throws IOException {
        if (value > 3) throw new IOException("转换失败 " + value);
        return "转换成功 " + value;
    }

    // 观察 Flux 的信号，阻塞等待完成或错误。
    private static void observe(Flux<?> flux) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        Disposable subscription = flux.subscribe(
                value -> System.out.println("onNext = " + value),
                error -> {
                    System.out.println("onError = " + error);
                    done.complete(null);
                },
                () -> {
                    System.out.println("onComplete");
                    done.complete(null);
                });
        try {
            // main 等待异步示例结束，onError 也是这个演示要观察的结果。
            done.orTimeout(5, TimeUnit.SECONDS).join();
        } finally {
            subscription.dispose();
        }
    }

    private static void chapter(String title) {
        System.out.println("\n========== " + title + " ==========");
    }

    private static void demo(String title) {
        System.out.println("\n--- " + title + " ---");
    }

    private record LookupResult(String key, String value, Throwable error) {}

    private static class UnknownKeyException extends RuntimeException {
        private UnknownKeyException(String key) {
            super(key);
        }
    }

    private static class BusinessException extends RuntimeException {
        private BusinessException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}

package cn.geekyspace.springreactive.reactor;

import org.reactivestreams.Publisher;
import org.reactivestreams.Subscription;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * <a href="https://projectreactor.io/docs/core/release/reference/coreFeatures/sinks.html">Reactor Sinks</a>
 * <p>
 * 通过 Sink 主动发出信号，通过 asFlux() 或 asMono() 把订阅入口交给下游。
 * 直接运行 main，观察并发发送、背压、历史重放和终止信号。
 */
public class ReactorSinks {

    private static final Sinks.EmitFailureHandler FAIL_FAST = Sinks.EmitFailureHandler.FAIL_FAST;

    public static void main(String[] args) throws Exception {
        lesson1ConcurrentEmission();  // 一、并发发送冲突与重试  many().replay().all()
        lesson2Unicast();             // 二、单播缓冲与队列溢出  many().unicast().onBackpressureBuffer()
        lesson3MulticastBuffer();     // 三、多播共享缓冲区与自动取消  many().multicast().onBackpressureBuffer()
        lesson4DirectMulticast();     // 四、对比直接多播的两种背压策略  many().multicast().directAllOrNothing() / directBestEffort()
        lesson5Replay();              // 五、  向晚到订阅者重放历史数据many().replay().limit(2)
        lesson6Unsafe();              // 六、由调用方保证信号串行发送  unsafe().many().unicast().onBackpressureBuffer()
        lesson7One();                 // 七、发送单个值、空完成或错误  one()
        lesson8Empty();               // 八、只发送完成或错误信号  empty()
    }


    /**
     * 演示：emitNext(1) 还没结束时，别的线程再发送 2、3、4 会怎样。
     * <p>
     * 做法：让生产线程卡在订阅者回调里，发送 1 就一直"进行中"，此时再发送必然冲突。
     * <ul>
     *   <li>1. tryEmitNext：返回失败码，不抛异常</li>
     *   <li>2. emitNext + FAIL_FAST：直接抛异常</li>
     *   <li>3. emitNext + busyLooping：冲突后重试，直到成功或超时</li>
     * </ul>
     * {@code replay().all()} 仅保存成功发送的值，最后用晚到订阅者验证。
     */
    private static void lesson1ConcurrentEmission() throws Exception {
        chapter("1. 并发发送：tryEmitNext、FAIL_FAST 和 busyLooping");
        CountDownLatch firstOnNext = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        Sinks.Many<Integer> replaySink = Sinks.many().replay().all();
        Flux<Integer> flux = replaySink.asFlux();

        // 注册订阅者。回调会在"发送者所在的线程"里同步执行。
        subscribe(flux.doOnNext(value -> {
            System.out.println("doOnNext: " + value);
            if (value == 1) {
                firstOnNext.countDown(); // 告诉主线程：发送 1 正在进行中
                await(releaseFirst);     // 在这里卡住，直到主线程放行
            }
        }), "实时订阅者");

        try (ExecutorService producer = Executors.newSingleThreadExecutor()) {
            // 主线程异步提交发送任务，不等它完成。
            Future<?> first = producer.submit(() -> replaySink.emitNext(1, FAIL_FAST));
            try {
                // 确保发送 1 正在进行中，再发送必然冲突
                await(firstOnNext);
                System.out.println("发送 1 正在进行中，尝试发送 2、3、4");

                // ① 返回失败：tryEmitNext(2) 返回 FAIL_NON_SERIALIZED，不抛异常。
                tryNext(replaySink, 2);

                // ② 抛出异常：FAIL_FAST 不重试，发送 3 时的并发冲突会抛出 EmissionException。
                try {
                    replaySink.emitNext(3, FAIL_FAST);
                } catch (Sinks.EmissionException error) {
                    System.out.println("emitNext(3, FAIL_FAST) 抛出 " + error.getReason());
                }

                // ③ 限时重试：发送 4 遇到冲突时，先放行生产线程，再重试。
                // busyLooping 从创建时开始计时，每次发送都要新建 handler。
                Sinks.EmitFailureHandler retry = Sinks.EmitFailureHandler.busyLooping(Duration.ofSeconds(2));
                // replaySink.emitNext(4, Sinks.EmitFailureHandler.busyLooping(Duration.ofSeconds(2)));
                replaySink.emitNext(4, (signal, result) -> {
                    releaseFirst.countDown(); // 不放行，发送 1 就无法结束，重试只会超时。
                    return retry.onEmitFailure(signal, result);
                });
            } finally {
                releaseFirst.countDown(); // 即使中途出错，也放行生产线程。
            }
            first.get(5, TimeUnit.SECONDS);
        }

        // 完成后再订阅：replay().all() 先重放成功发送的 1、4，再发出 onComplete。
        replaySink.emitComplete(FAIL_FAST);
        subscribe(flux, "晚到订阅者");
    }

    /**
     * 单播 Sink 只接受一个订阅者；订阅前或没有请求时，可以先缓冲数据。
     */
    private static void lesson2Unicast() {
        chapter("2. unicast：缓冲数据，只接受一个订阅者");
        Sinks.Many<Integer> sink = Sinks.many().unicast().onBackpressureBuffer(new ArrayBlockingQueue<>(2));
        Flux<Integer> flux = sink.asFlux();

        // ① 缓冲与溢出：队列只能存两个元素。
        tryNext(sink, 1); // 还没有订阅者，1 先入队。
        BaseSubscriber<Integer> subscriber = subscribe(flux, "首位订阅者", 0); // 先订阅，不请求数据。
        tryNext(sink, 2); // 没有请求，2 也入队。
        tryNext(sink, 3); // 队列已满，返回 FAIL_OVERFLOW。

        // ② 单播限制：拒绝第二位订阅者，向其发出 onError。
        subscribe(flux, "第二位订阅者");

        // ③ 完成不丢弃缓冲：首位订阅者请求 2 个元素后，先收到 1、2，再收到 onComplete。
        sink.emitComplete(FAIL_FAST);
        System.out.println("首位订阅者 request(2)，消费完缓冲区再收到 onComplete");
        subscriber.request(2);
    }

    /**
     * 多播 Sink 的订阅者共享同一个缓冲区。首位订阅者到来前也可以先缓冲数据。
     */
    private static void lesson3MulticastBuffer() {
        chapter("3. multicast().onBackpressureBuffer()：共享缓冲区");
        Sinks.Many<Integer> sink = Sinks.many().multicast().onBackpressureBuffer();
        Flux<Integer> flux = sink.asFlux();

        // ① 按最少的需求交付：慢订阅者没请求，快订阅者也要等。
        subscribe(flux, "快订阅者");
        BaseSubscriber<Integer> slow = subscribe(flux, "慢订阅者", 0);
        tryNext(sink, 1); // 1 入队，暂不交付。
        System.out.println("慢订阅者 request(2)");
        slow.request(2); // 两位订阅者都收到 1，慢订阅者还可以再收一个。

        // ② 缓冲不是重放：晚到订阅者能收到尚未出队的元素，但 1 已交付。
        subscribe(flux, "晚到订阅者");
        tryNext(sink, 2); // 三位订阅者都收到 2。
        sink.emitComplete(FAIL_FAST);

        // ③ 最后一位订阅者取消：autoCancel=true 时 Sink 完全关闭；false 时仍能接收新订阅。
        for (boolean autoCancel : new boolean[]{true, false}) {
            System.out.printf("%n最后一位订阅者取消，autoCancel = %s%n", autoCancel);
            Sinks.Many<Integer> buffered = Sinks.many().multicast().onBackpressureBuffer(8, autoCancel);
            BaseSubscriber<Integer> first = subscribe(buffered.asFlux(), "原订阅者");
            buffered.emitNext(1, FAIL_FAST);
            first.cancel();
            subscribe(buffered.asFlux(), "新订阅者");
            System.out.println("发送 2");
            buffered.emitNext(2, FAIL_FAST); // 只有 autoCancel=false 时，新订阅者才收到 2。
            buffered.emitComplete(FAIL_FAST);
        }
    }

    /**
     * 直接多播不缓冲数据；用相同的请求顺序对比两种背压策略。
     */
    private static void lesson4DirectMulticast() {
        chapter("4. 直接多播：两种策略使用相同的请求顺序");

        // ① 全有或全无：慢订阅者还没请求，发送 1 返回 FAIL_OVERFLOW，谁都收不到。
        System.out.println("directAllOrNothing：所有订阅者都有需求才发送，否则整体失败");
        compareDirectMulticast(Sinks.many().multicast().directAllOrNothing());

        // ② 尽力发送：只有快订阅者收到 1，发送结果仍是 OK。
        System.out.println("\ndirectBestEffort：只发给有需求的订阅者，其余跳过");
        compareDirectMulticast(Sinks.many().multicast().directBestEffort());
    }

    private static void compareDirectMulticast(Sinks.Many<Integer> sink) {
        Flux<Integer> flux = sink.asFlux();
        subscribe(flux, "快订阅者");
        BaseSubscriber<Integer> slow = subscribe(flux, "慢订阅者", 0);
        tryNext(sink, 1); // 此时只有快订阅者有需求。
        System.out.println("慢订阅者 request(1)");
        slow.request(1);
        tryNext(sink, 2); // 两位订阅者都有需求，都收到 2。
        sink.emitComplete(FAIL_FAST);
    }

    /**
     * {@code replay().limit(2)} 为新订阅者保留最近两个元素。
     * {@code all()} 保留全部历史，也可以用带 {@code Duration} 的 {@code limit()} 限制保留时间。
     */
    private static void lesson5Replay() {
        chapter("5. replay().limit(2)：晚到订阅者先收历史，再收实时数据");
        Sinks.Many<Integer> sink = Sinks.many().replay().limit(2);
        Flux<Integer> flux = sink.asFlux();

        // ① 早到订阅者实时收到 1、2、3。
        subscribe(flux, "早到订阅者");
        for (int value = 1; value <= 3; value++) {
            sink.emitNext(value, FAIL_FAST);
        }

        // ② 晚到订阅者只收到重放的 2、3，不会收到 1。
        subscribe(flux, "晚到订阅者");

        // ③ 新发出的 4 和完成信号，两位订阅者都会收到。
        sink.emitNext(4, FAIL_FAST);
        sink.emitComplete(FAIL_FAST);
    }

    /**
     * {@code Sinks.unsafe()} 不检测并发发送，调用方必须保证发送操作不重叠。
     */
    private static void lesson6Unsafe() {
        chapter("6. unsafe().many()：调用方负责串行发信号");
        Sinks.Many<Integer> sink = Sinks.unsafe().many().unicast().onBackpressureBuffer();
        subscribe(sink.asFlux(), "订阅者");

        // 这里由主线程依次发送值和完成信号，不会并发发送。
        sink.emitNext(1, FAIL_FAST);
        sink.emitComplete(FAIL_FAST);
    }

    /**
     * {@code Sinks.one()} 通过 {@code asMono()} 提供最多一个值，以下三种结果各用一个 Sink。
     */
    private static void lesson7One() {
        chapter("7. Sinks.one()：有值完成、空完成或失败");

        // ① 有值完成：emitValue() 先发 onNext，再自动发 onComplete。
        Sinks.One<String> value = Sinks.one();
        subscribe(value.asMono(), "先订阅");
        value.emitValue("查询结果", FAIL_FAST);
        subscribe(value.asMono(), "后订阅"); // 同样收到结果和完成信号。
        // 已终止，再次发送会返回 FAIL_TERMINATED。
        System.out.println("再次 tryEmitValue → " + value.tryEmitValue("另一结果"));

        // ② 空完成：只有 onComplete，没有 onNext。
        Sinks.One<String> empty = Sinks.one();
        subscribe(empty.asMono(), "空结果");
        empty.emitEmpty(FAIL_FAST);

        // ③ 错误结束：收到 onError，不会再收到 onComplete。
        Sinks.One<String> failed = Sinks.one();
        subscribe(failed.asMono(), "查询失败");
        failed.emitError(new IllegalStateException("查询超时"), FAIL_FAST);
    }

    /**
     * {@code Sinks.empty()} 只发完成或错误信号；用 {@code Mono<Void>} 表示不等待数据。
     */
    private static void lesson8Empty() {
        chapter("8. Sinks.empty()：发出完成或错误信号");

        // ① 正常完成：等待者收到 onComplete；thenReturn() 在完成后发出后续值。
        Sinks.Empty<Void> ready = Sinks.empty();
        subscribe(ready.asMono(), "等待就绪");
        subscribe(ready.asMono().thenReturn("开始下一步"), "后续操作");
        ready.emitEmpty(FAIL_FAST);

        // ② 错误结束：等待者收到 onError，而不是 onComplete。
        Sinks.Empty<Void> failed = Sinks.empty();
        subscribe(failed.asMono(), "等待失败");
        failed.emitError(new IllegalStateException("初始化失败"), FAIL_FAST);
    }

    private static void tryNext(Sinks.Many<Integer> sink, int value) {
        Sinks.EmitResult result = sink.tryEmitNext(value);
        String explanation = switch (result) {
            case OK -> "发送成功";
            case FAIL_TERMINATED -> "Sink 已终止（完成或出错）";
            case FAIL_OVERFLOW -> "无剩余容量";
            case FAIL_CANCELLED -> "已被订阅者取消";
            case FAIL_NON_SERIALIZED -> "发送未串行化（并发冲突）";
            case FAIL_ZERO_SUBSCRIBER -> "尚无订阅者，且无法缓冲";
        };
        System.out.printf("tryEmitNext(%d) → %s：%s%n", value, result, explanation);
    }

    private static <T> BaseSubscriber<T> subscribe(Publisher<T> publisher, String name) {
        return subscribe(publisher, name, Long.MAX_VALUE);
    }

    private static <T> BaseSubscriber<T> subscribe(Publisher<T> publisher, String name, long initialDemand) {
        BaseSubscriber<T> subscriber = new BaseSubscriber<>() {
            @Override
            protected void hookOnSubscribe(Subscription subscription) {
                if (initialDemand > 0) {
                    this.request(initialDemand);
                }
            }

            @Override
            protected void hookOnNext(T value) {
                System.out.printf("[%s] onNext = %s%n", name, value);
            }

            @Override
            protected void hookOnError(Throwable error) {
                System.out.printf("[%s] onError = %s%n", name, error.getMessage());
            }

            @Override
            protected void hookOnComplete() {
                System.out.printf("[%s] onComplete%n", name);
            }
        };
        publisher.subscribe(subscriber);
        return subscriber;
    }


    /**
     * 让当前线程最多等 5 秒，直到对应的锁存器计数归零。
     */
    private static void await(CountDownLatch latch) {
        try {
            // await 只等待，不减少计数；由另一个线程调用 countDown() 发出信号。
            // 已归零则立即返回 true，等到归零也返回 true；超时返回 false，所以用 ! 判断超时。
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("等待并发演示信号超时");
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt(); // 恢复被 InterruptedException 清除的中断标记。
            throw new IllegalStateException("并发演示被中断", error);
        }
    }

    private static void chapter(String title) {
        System.out.println("\n========== " + title + " ==========");
    }
}

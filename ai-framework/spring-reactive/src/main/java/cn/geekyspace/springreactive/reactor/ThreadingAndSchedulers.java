package cn.geekyspace.springreactive.reactor;

import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * <a href="https://projectreactor.io/docs/core/release/reference/coreFeatures/schedulers.html">线程与调度器</a>
 * <p>
 * Reactor Core 文档示例。subscribeOn 调度上游订阅，publishOn 切换下游处理信号的线程。
 * 直接运行 main，观察日志方括号里的线程名。
 */
public class ThreadingAndSchedulers {

    private static final Duration WAIT_TIMEOUT = Duration.ofSeconds(5);

    public static void main(String[] args) throws Exception {
        // 只看某一节时，注释掉其他调用。
        lesson1DefaultThread();      // 一、默认执行线程
        lesson2SchedulerFactories(); // 二、常用调度器一览
        lesson3BlockingWork();       // 三、封装阻塞调用
        lesson4Interval();           // 四、操作符自带调度器
        lesson5PublishOn();          // 五、publishOn 切换下游线程
        lesson6SubscribeOn();        // 六、subscribeOn 调度上游订阅
        lesson7CombineSchedulers();  // 七、组合两种切换
    }

    // 1. 同步链默认在调用 subscribe() 的线程上执行。
    private static void lesson1DefaultThread() throws InterruptedException {
        chapter("1. 在 main 组装，在新线程订阅");

        Mono<String> mono = Mono.just("hello").map(msg -> {
            printThread("map 收到 " + msg);
            return msg + " Reactor";
        });
        printThread("Mono 组装完成");

        Thread subscriber = Thread.ofPlatform().name("subscribe-thread").start(() -> {
            printThread("调用 subscribe()");
            mono.subscribe(value -> printThread("onNext = " + value));
        });
        subscriber.join(); // 此例同步执行，订阅线程退出时序列已完成。
    }

    // 2. Scheduler 调度任务，也可以为定时操作符提供时钟。
    private static void lesson2SchedulerFactories() {
        chapter("2. 常用调度器");

        runOn(Schedulers.immediate(), "immediate() → 无操作的 Scheduler");
        runOn(Schedulers.single(), "single() → 单个可重用线程");
        runOn(Schedulers.single(), "single() → 仍然是同一个线程");
        runOn(Schedulers.parallel(), "parallel() → 线程数等于 CPU 核数，适合并行计算");

        Scheduler dedicated = Schedulers.newSingle("dedicated");
        try {
            runOn(dedicated, "newSingle() → 专用线程，需手动 dispose");
        } finally {
            dedicated.dispose();
        }

        try (ExecutorService executor = Executors.newSingleThreadExecutor(Thread.ofPlatform().name("existing").factory())) {
            Scheduler adapted = Schedulers.fromExecutorService(executor);
            try {
                runOn(adapted, "fromExecutorService() → 使用已有线程池");
            } finally {
                adapted.dispose();
            }
        }
    }

    private static void runOn(Scheduler scheduler, String message) {
        Mono.fromRunnable(() -> printThread(message))
                .subscribeOn(scheduler)
                .block(WAIT_TIMEOUT);
    }

    // 3. fromCallable 把阻塞调用推迟到订阅时，再由 subscribeOn 调度到 boundedElastic。
    private static void lesson3BlockingWork() {
        chapter("3. 用 boundedElastic 封装阻塞调用");

        // 共享 boundedElastic 默认复用平台线程，并限制并发和队列大小。
        // Java 21+ 加上 JVM 参数 -Dreactor.schedulers.defaultBoundedElasticOnVirtualThreads=true 后，每个任务使用一个新虚拟线程。
        Mono.fromCallable(() -> {
                    printThread("开始阻塞调用，isVirtual = " + Thread.currentThread().isVirtual());
                    Thread.sleep(30); // 模拟同步 I/O 等待。
                    return "读取完成";
                }).subscribeOn(Schedulers.boundedElastic())
                .doOnNext(value -> printThread("onNext = " + value)).block(WAIT_TIMEOUT);

        // Reactor 通过 NonBlocking 标记识别这些工作线程。
        demo("默认 single 和 parallel 的工作线程会拒绝 Reactor 的 block()");
        for (Scheduler scheduler : List.of(Schedulers.single(), Schedulers.parallel())) {
            Mono.fromRunnable(() -> {
                try {
                    // hide() 让 block() 走带线程检查的通用路径。
                    Mono.just("result").hide().block(WAIT_TIMEOUT);
                } catch (IllegalStateException error) {
                    printThread(error.getMessage());
                    return;
                }
                throw new AssertionError("预期当前线程拒绝 block()");
            }).subscribeOn(scheduler).block(WAIT_TIMEOUT);
        }
    }

    // 4. interval 用自己的调度器定时发出数据。
    private static void lesson4Interval() throws Exception {
        chapter("4. interval 的默认与自定义调度器");

        demo("默认使用 parallel()");
        subscribeAndWait(Flux.interval(Duration.ofMillis(300)).take(2));

        demo("显式传入 newSingle()");
        Scheduler timer = Schedulers.newSingle("interval-timer");
        try {
            subscribeAndWait(Flux.interval(Duration.ofMillis(300), timer).take(2));
        } finally {
            timer.dispose();
        }
    }

    // 5. publishOn 用一个工作线程依次把信号交给下游。
    private static void lesson5PublishOn() throws Exception {
        chapter("5. publishOn：切换后续操作符的执行线程");
        Scheduler downstream = Schedulers.newParallel("publish-on", 4);
        try {
            subscribeAndWait(source()
                    .map(ThreadingAndSchedulers::addTen) // main
                    .publishOn(downstream)
                    .map(ThreadingAndSchedulers::formatValue) // publish-on-N
            );
        } finally {
            downstream.dispose();
        }
    }

    // 6. subscribeOn 把上游订阅和请求调度到工作线程，通常放在源附近。
    private static void lesson6SubscribeOn() throws Exception {
        chapter("6. subscribeOn：切换源的订阅线程");
        Scheduler upstream = Schedulers.newParallel("subscribe-on", 4);
        try {
            demo("紧跟数据源（常规用法）");
            // 这里的源是同步的，两个 map 都在源发出数据的 subscribe-on-N 线程运行。
            subscribeAndWait(source()
                    .subscribeOn(upstream)
                    .map(ThreadingAndSchedulers::addTen)
                    .map(ThreadingAndSchedulers::formatValue));

            demo("单个 subscribeOn 位置不影响效果");
            subscribeAndWait(source().map(ThreadingAndSchedulers::addTen)
                    .subscribeOn(upstream)
                    .map(ThreadingAndSchedulers::formatValue));

            demo("三个 subscribeOn：订阅逐层接力，离源最近的 upstream 决定数据线程");
            // 订阅向上游传递，doFirst 在每次切换前打印当前线程。
            // main → parallel-N → single-N → subscribe-on-N → 数据源
            subscribeAndWait(source()
                    .subscribeOn(upstream)
                    .doFirst(() -> printThread("③ 订阅即将进入 upstream"))
                    .subscribeOn(Schedulers.single())
                    .doFirst(() -> printThread("② 订阅即将进入 single"))
                    .subscribeOn(Schedulers.parallel())
                    .doFirst(() -> printThread("① 订阅即将进入 parallel"))
                    .map(ThreadingAndSchedulers::addTen)
                    .map(ThreadingAndSchedulers::formatValue));
        } finally {
            upstream.dispose();
        }
    }

    // 7. 订阅向上游传递，数据向下游传递。
    private static void lesson7CombineSchedulers() throws Exception {
        chapter("7. 同时使用 subscribeOn 和 publishOn");
        Scheduler upstream = Schedulers.newSingle("source");
        Scheduler downstream = Schedulers.newSingle("downstream");
        try {
            subscribeAndWait(source()
                    .subscribeOn(upstream)
                    .map(ThreadingAndSchedulers::addTen) // source-N
                    .publishOn(downstream)
                    .map(ThreadingAndSchedulers::formatValue)); // downstream-N
        } finally {
            downstream.dispose();
            upstream.dispose();
        }
    }

    private static Flux<Integer> source() {
        return Flux.range(1, 2).doFirst(() -> printThread("订阅到达数据源")).doOnRequest(n -> printThread("数据源收到 request(" + n + ")"));
    }

    private static int addTen(int value) {
        printThread("第一个 map 收到 " + value);
        return 10 + value;
    }

    private static String formatValue(int value) {
        printThread("第二个 map 收到 " + value);
        return "value " + value;
    }

    private static void subscribeAndWait(Flux<?> flux) throws Exception {
        CompletableFuture<Void> done = new CompletableFuture<>();
        printThread("调用 subscribe()");
        Disposable subscription = flux.subscribe(value -> printThread("onNext = " + value), done::completeExceptionally, () -> {
            printThread("onComplete");
            done.complete(null);
        });
        try {
            // 限时等待流完成或报错，避免各节日志交错。
            done.get(WAIT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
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

    private static void printThread(String message) {
        System.out.printf("%-25s%s%n", "[" + Thread.currentThread().getName() + "]", message);
    }

}

package cn.geekyspace.springreactive.webflux.core;

import org.springframework.core.codec.DecodingException;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.codec.multipart.*;
import org.springframework.http.server.reactive.HttpHandler;
import org.springframework.http.server.reactive.ReactorHttpHandlerAdapter;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.ServerWebInputException;
import org.springframework.web.server.WebFilterChain;
import org.springframework.web.server.adapter.WebHttpHandlerBuilder;
import org.springframework.web.server.handler.ResponseStatusExceptionHandler;
import reactor.core.publisher.Mono;
import reactor.netty.http.server.HttpServer;

import java.util.StringJoiner;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Multipart Data（多部分数据）
 *
 * <p>比较三种读取方式的数据交付粒度和时机。
 *
 * <ul>
 *     <li>聚合读取：{@link MultipartHttpMessageReader}
 *         等待所有 Part 解析完成，按名称分组并由 Exchange 缓存结果。</li>
 *     <li>逐个读取：{@link DefaultPartHttpMessageReader}
 *         每解析完成一个 Part 即可交付，大文件可能暂存到磁盘。</li>
 *     <li>事件读取：{@link PartEventHttpMessageReader}
 *         逐个交付 PartEvent，支持文件边接收边处理。</li>
 * </ul>
 *
 * @see <a href="https://docs.spring.io/spring-framework/reference/web/webflux/reactive-spring.html#webflux-multipart">官方文档</a>
 */
public class Lesson4MultipartData {

    // 基础配置
    private static final String HOST = "127.0.0.1";
    private static final int PORT = 8084;
    private static final String UPLOAD_PATH = "/upload";

    // 保存过滤器读取的 Multipart 数据引用，用于验证缓存
    private static final String FILTER_PARTS = Lesson4MultipartData.class.getName() + ".parts";

    public static void main(String[] args) {
        // A1. 为三种读取方式分别定义函数式端点
        RouterFunction<ServerResponse> routes = RouterFunctions.route()
                .POST(UPLOAD_PATH, Lesson4MultipartData::showMultipart)
                .POST(UPLOAD_PATH + "/parts", Lesson4MultipartData::showParts)
                .POST(UPLOAD_PATH + "/events", Lesson4MultipartData::countEvents)
                .build();

        // A2. 将路由转换为 WebHandler，组装过滤器和异常处理器
        HttpHandler handler = WebHttpHandlerBuilder.webHandler(RouterFunctions.toWebHandler(routes))
                .filter(Lesson4MultipartData::readMultipartInFilter)
                .exceptionHandler(new ResponseStatusExceptionHandler())
                .build();

        // 启动 Reactor Netty，将请求交给 Spring 处理
        var server = HttpServer.create().host(HOST).port(PORT)
                .handle(new ReactorHttpHandlerAdapter(handler))
                .bindNow();

        // 打印测试命令，等待服务器关闭并释放资源
        try {
            printTestCommands("http://" + HOST + ":" + server.port());
            server.onDispose().block();
        } finally {
            server.disposeNow();
        }
    }

    // ==================== B. 三种 Multipart 读取方式 ====================

    // B1. 聚合读取 Mono<MultiValueMap<String, Part>>：WebFilter 首次读取，触发 Multipart 解析与缓存
    private static Mono<Void> readMultipartInFilter(ServerWebExchange exchange, WebFilterChain chain) {
        var request = exchange.getRequest();

        // 仅拦截 POST /upload，其他两个端点需要直接消费原始请求体
        if (!HttpMethod.POST.equals(request.getMethod()) || !UPLOAD_PATH.equals(request.getPath().value())) {
            return chain.filter(exchange);
        }

        return exchange.getMultipartData()
                // 将 Multipart 解码异常转换为 HTTP 400
                .onErrorMap(DecodingException.class,
                        error -> new ServerWebInputException("无法解析 Multipart 请求体", null, error))
                // 保存对象引用，用于后续验证。实际缓存由 DefaultServerWebExchange 负责
                .doOnNext(parts -> exchange.getAttributes().put(FILTER_PARTS, parts))
                // 等待解析完成后，再执行后续处理链
                .then(Mono.defer(() -> chain.filter(exchange)));
    }

    // B2. 聚合读取：Handler 再次读取，复用当前请求已缓存的解析结果
    private static Mono<ServerResponse> showMultipart(ServerRequest request) {
        var exchange = request.exchange();

        return exchange.getMultipartData().flatMap(parts -> {
            var body = new StringJoiner("\n", "", "\n");

            body.add("parts: " + parts.keySet());

            // 同名字段归为一组，例如 skills -> [Java, Kotlin]。
            parts.forEach((name, values) -> {
                var summaries = values.stream().map(Lesson4MultipartData::describePart).toList();
                body.add(name + ": " + summaries);
            });

            // 缓存的是 Part 映射，文件内容仍应按一次性流处理。
            boolean sameInstance = exchange.getAttribute(FILTER_PARTS) == parts;
            body.add("sameInstance: " + (parts.isEmpty() ? "n/a" : sameInstance));
            return writeText(body.toString());
        });
    }

    // B3. 逐个读取 Flux<Part>：串行生成摘要，清理当前 Part 后再处理下一个
    private static Mono<ServerResponse> showParts(ServerRequest request) {
        return request.bodyToFlux(Part.class)
                .concatMap(part -> Mono.usingWhen(
                        Mono.just(part),
                        value -> Mono.fromSupplier(() -> value.name() + ": " + describePart(value)),
                        Part::delete
                ))
                .collectList()
                .flatMap(lines -> writeText(String.join("\n", lines) + "\n"));
    }

    // B4. 事件读取 Flux<PartEvent>：边接收边统计，无需等待整个文件
    private static Mono<ServerResponse> countEvents(ServerRequest request) {
        return request.bodyToFlux(PartEvent.class)
                // 为每次订阅创建独立的统计对象，依次累加每个事件
                .reduceWith(UploadStats::new, UploadStats::add)
                // 释放上游支持丢弃回调的操作符所丢弃的事件缓冲区
                .doOnDiscard(PartEvent.class, event -> DataBufferUtils.release(event.content()))
                // 所有事件处理完成后，返回统计结果
                .flatMap(stats -> writeText(stats.summary()));
    }

    // B5. 上传统计：一个 Part 可以对应一个或多个 PartEvent
    private static final class UploadStats {

        private long parts;       // Part 总数（普通字段 + 文件）
        private long events;      // 事件总数
        private long fileChunks;  // 非空文件分块数
        private long fileBytes;   // 文件总字节数

        private String summary() {
            return String.join("\n",
                    "parts: " + parts,
                    "events: " + events,
                    "fileChunks: " + fileChunks,
                    "fileBytes: " + fileBytes
            ) + "\n";
        }

        private UploadStats add(PartEvent event) {
            var content = event.content();

            try {
                // 每接收到一个事件，事件总数加 1
                events++;

                // isLast 表示当前 Part 的最后一个事件
                // 普通字段通常只有一个事件，文件可能包含多个事件
                if (event.isLast()) {
                    parts++;
                }

                // 仅统计非空文件分块，排除普通字段和空内容事件
                if (event instanceof FilePartEvent && content.readableByteCount() > 0) {
                    fileChunks++;
                    fileBytes += content.readableByteCount();
                }

                // 返回当前统计对象，继续累加下一个事件
                return this;
            } finally {
                // 当前事件处理完成后立即释放 DataBuffer，避免内存泄漏
                DataBufferUtils.release(content);
            }
        }
    }

    // ==================== C. 公共方法 ====================

    // C1. 根据 Part 类型提取摘要，不读取文件内容
    private static String describePart(Part part) {
        return switch (part) {
            case FormFieldPart field -> "field(" + field.value() + ")";
            case FilePart file -> "file(" + file.filename() + ")";
            default -> "part(" + part.headers().getContentType() + ")";
        };
    }

    // C2. 写入 UTF-8 纯文本响应
    private static Mono<ServerResponse> writeText(String body) {
        return ServerResponse.ok().contentType(new MediaType(MediaType.TEXT_PLAIN, UTF_8)).bodyValue(body);
    }

    // D. 打印分步测试命令
    private static void printTestCommands(String baseUrl) {
        String url = baseUrl + UPLOAD_PATH;
        String upload = "printf 'Hello WebFlux\\n' | curl -i -F 'name=Joel' -F 'skills=Java'"
                + " -F 'skills=Kotlin' -F 'file=@-;filename=demo.txt' " + url;
        String events = "dd if=/dev/zero bs=1024 count=512 2>/dev/null | curl -i"
                + " -F 'name=Joel' -F 'file=@-;filename=demo.bin' " + url + "/events";

        System.out.print("""
                
                # 1. 聚合读取（两个 skills 合为一组，sameInstance: true）
                {upload}
                
                # 2. 逐个读取（按提交顺序输出 4 个 Part，两个 skills 各占一行）
                {upload}/parts
                
                # 3. 事件读取（parts: 2，fileBytes: 524288，fileChunks 不固定）
                {events}
                
                # 4. 普通 URL 编码表单（parts: []）
                curl -i -d 'name=Joel&skills=Java&skills=Kotlin' {url}
                """.replace("{upload}", upload)
                .replace("{events}", events)
                .replace("{url}", url));
    }
}

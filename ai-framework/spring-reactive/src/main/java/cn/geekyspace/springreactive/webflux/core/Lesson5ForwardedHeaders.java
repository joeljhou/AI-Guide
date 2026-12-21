package cn.geekyspace.springreactive.webflux.core;

import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.HttpHandler;
import org.springframework.http.server.reactive.ReactorHttpHandlerAdapter;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.adapter.ForwardedHeaderTransformer;
import org.springframework.web.server.adapter.WebHttpHandlerBuilder;
import reactor.core.publisher.Mono;
import reactor.netty.http.server.HttpServer;

import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Forwarded Headers（代理转发头）
 *
 * <p>演示 {@link ForwardedHeaderTransformer} 的三种处理方式：
 * <ol>
 *     <li>{@code transform}：还原请求信息，并移除转发头</li>
 *     <li>{@code remove-only}：仅移除转发头</li>
 *     <li>{@code off}：不处理转发头</li>
 * </ol>
 *
 * <p>仅用于本地演示，通过 {@code curl} 模拟反向代理添加的请求头。
 *
 * @see <a href="https://docs.spring.io/spring-framework/reference/web/webflux/reactive-spring.html#webflux-forwarded-headers">官方文档</a>
 */
public class Lesson5ForwardedHeaders {

    // 基础配置
    private static final String HOST = "127.0.0.1";
    private static final int PORT = 8085;
    private static final String MODE = "transform"; // transform / remove-only / off

    private static final List<String> FORWARDED_HEADERS = List.of(
            "Forwarded", "X-Forwarded-For", "X-Forwarded-Proto", "X-Forwarded-Host",
            "X-Forwarded-Port", "X-Forwarded-Prefix", "X-Forwarded-Ssl"
    );

    public static void main(String[] args) {
        // A. 配置代理转发头处理方式
        HttpHandler handler = createHttpHandlerBuilder().build();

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

    private static WebHttpHandlerBuilder createHttpHandlerBuilder() {
        var builder = WebHttpHandlerBuilder.webHandler(Lesson5ForwardedHeaders::showRequest);

        switch (MODE) {
            // 还原请求信息，并移除转发头
            case "transform" -> {
                var transformer = new ForwardedHeaderTransformer();
                builder.forwardedHeaderTransformer(transformer);
            }

            // 仅移除转发头，不修改请求信息
            case "remove-only" -> {
                var transformer = new ForwardedHeaderTransformer();
                transformer.setRemoveOnly(true);
                builder.forwardedHeaderTransformer(transformer);
            }

            // 不注册转换器，保留原始请求信息
            case "off" -> {
            }

            default -> throw new IllegalArgumentException("未知模式：" + MODE);
        }
        return builder;
    }

    // B. 查看应用实际接收到的请求信息
    private static Mono<Void> showRequest(ServerWebExchange exchange) {
        var request = exchange.getRequest();
        var path = request.getPath();
        var remote = request.getRemoteAddress();

        // 检查请求中仍然存在的转发头（Spring 6.x 使用 containsKey，7.x 使用 containsHeader）
        var remainingHeaders = FORWARDED_HEADERS.stream().filter(request.getHeaders()::containsKey).toList();

        String body = String.join("\n",
                "uri: " + request.getURI(),
                "remoteIp: " + (remote == null ? null : remote.getHostString()),
                "contextPath: " + path.contextPath(),
                "pathWithinApplication: " + path.pathWithinApplication(),
                "remainingHeaders: " + remainingHeaders
        ) + "\n";
        return writeText(exchange, body);
    }

    // C. 写入 UTF-8 纯文本响应
    private static Mono<Void> writeText(ServerWebExchange exchange, String body) {
        var response = exchange.getResponse();
        response.getHeaders().setContentType(new MediaType(MediaType.TEXT_PLAIN, UTF_8));
        return response.writeWith(Mono.just(response.bufferFactory().wrap(body.getBytes(UTF_8))));
    }

    // D. 打印分步测试命令
    private static void printTestCommands(String baseUrl) {
        String xForwarded = "-H 'X-Forwarded-For: 203.0.113.10' -H 'X-Forwarded-Proto: https'"
                + " -H 'X-Forwarded-Host: api.geekyspace.cn' -H 'X-Forwarded-Port: 443'";

        System.out.print("""
                
                # 当前模式：{mode}
                
                # 1. 普通请求
                curl -i {url}
                
                # 2. Forwarded（transform 模式下 remoteIp 为 203.0.113.10）
                curl -i {url} -H 'Forwarded: for=203.0.113.10;proto=https;host=api.geekyspace.cn'
                
                # 3. X-Forwarded-*（对比标准转发头）
                curl -i {url} {xForwarded}
                
                # 4. 路径前缀（transform 模式下 contextPath 为 /api）
                curl -i {url} {xForwarded} -H 'X-Forwarded-Prefix: /api'
                """.replace("{mode}", MODE)
                .replace("{url}", baseUrl + "/visit")
                .replace("{xForwarded}", xForwarded));
    }
}

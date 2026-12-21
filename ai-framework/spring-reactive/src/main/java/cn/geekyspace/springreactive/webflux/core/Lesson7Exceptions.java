package cn.geekyspace.springreactive.webflux.core;

import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.HttpHandler;
import org.springframework.http.server.reactive.ReactorHttpHandlerAdapter;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.reactive.handler.WebFluxResponseStatusExceptionHandler;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import org.springframework.web.server.adapter.WebHttpHandlerBuilder;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.http.server.HttpServer;

import java.time.Duration;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Exceptions（异常处理）
 *
 * <p>对比 HTTP 错误状态与 Reactor 错误信号，观察异常如何逐级恢复。
 *
 * @see <a href="https://docs.spring.io/spring-framework/reference/web/webflux/reactive-spring.html#webflux-exception-handler">官方文档</a>
 */
@Slf4j
public class Lesson7Exceptions {

    private static final String HOST = "127.0.0.1";
    private static final int PORT = 8087;

    public static void main(String[] args) {
        HttpHandler handler = WebHttpHandlerBuilder.webHandler(Lesson7Exceptions::handleRequest)
                .filter(Lesson7Exceptions::logFilter, Lesson7Exceptions::blockPath)
                // A 尝试写入 400 JSON，B 记录剩余异常，最后由内置处理器匹配状态码。
                .exceptionHandler(
                        Lesson7Exceptions::handleBadRequest,
                        Lesson7Exceptions::logException,
                        new WebFluxResponseStatusExceptionHandler()
                ).build();

        var server = HttpServer.create().host(HOST).port(PORT)
                .handle(new ReactorHttpHandlerAdapter(handler))
                .bindNow();

        try {
            printTestCommands("http://" + HOST + ":" + server.port());
            server.onDispose().block();
        } finally {
            server.disposeNow();
        }
    }

    private static Mono<Void> logFilter(ServerWebExchange exchange, WebFilterChain chain) {
        log.info("Filter A: before {}", exchange.getRequest().getPath());
        return chain.filter(exchange)
                .then(Mono.<Void>fromRunnable(() -> log.info("Filter A: after")))
                .doOnError(ex -> log.info("Filter A: error {}", ex.getClass().getSimpleName()))
                .doFinally(signal -> log.info("Filter A: {}", signal));
    }

    private static Mono<Void> blockPath(ServerWebExchange exchange, WebFilterChain chain) {
        return switch (exchange.getRequest().getPath().value()) {
            case "/blocked" -> {
                var response = exchange.getResponse();
                response.setStatusCode(HttpStatus.FORBIDDEN);
                yield response.setComplete();
            }
            case "/denied" -> Mono.error(new ResponseStatusException(HttpStatus.FORBIDDEN));
            default -> chain.filter(exchange);
        };
    }

    private static Mono<Void> handleRequest(ServerWebExchange exchange) {
        log.info("WebHandler");
        return switch (exchange.getRequest().getPath().value()) {
            case "/bad-request" -> Mono.error(new IllegalArgumentException("Invalid request"));
            case "/not-found" -> Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND));
            // DefaultWebFilterChain 的 Mono.defer 也会把同步抛出的异常变成 onError。
            case "/conflict" -> throw new ConflictException();
            case "/error" -> Mono.error(new IllegalStateException("Unexpected error"));
            case "/committed" -> streamThenFail(exchange.getResponse());
            default -> writeBody(exchange.getResponse(),
                    new MediaType(MediaType.TEXT_PLAIN, UTF_8), "Hello world\n");
        };
    }

    private static Mono<Void> handleBadRequest(ServerWebExchange exchange, Throwable ex) {
        log.info("ExceptionHandler A: {}", ex.getClass().getSimpleName());
        var response = exchange.getResponse();
        // /bad-request 与 /committed 使用同一种异常，区别在于响应是否已提交。
        if (!(ex instanceof IllegalArgumentException) || response.isCommitted()
                || !response.setStatusCode(HttpStatus.BAD_REQUEST)) {
            return Mono.error(ex);
        }
        return writeBody(response, MediaType.APPLICATION_JSON, """
                {"code":400,"message":"Invalid request"}
                """);
    }

    private static Mono<Void> logException(ServerWebExchange exchange, Throwable ex) {
        log.info("ExceptionHandler B: {} (committed={})",
                ex.getClass().getSimpleName(), exchange.getResponse().isCommitted());
        return Mono.error(ex);
    }

    private static Mono<Void> streamThenFail(ServerHttpResponse response) {
        response.setStatusCode(HttpStatus.OK);
        response.getHeaders().setContentType(MediaType.TEXT_EVENT_STREAM);
        Mono<DataBuffer> firstEvent = Mono.fromSupplier(() ->
                response.bufferFactory().wrap("data: first event\n\n".getBytes(UTF_8)));

        // 刷出第一条 SSE 事件，稍后用与 /bad-request 同类型的异常结束流。
        return response.writeAndFlushWith(Flux.concat(
                Mono.just(firstEvent),
                Mono.delay(Duration.ofMillis(250))
                        .then(Mono.error(new IllegalArgumentException("Stream failed after the first event")))));
    }

    private static Mono<Void> writeBody(ServerHttpResponse response, MediaType contentType, String body) {
        response.getHeaders().setContentType(contentType);
        return response.writeWith(Mono.fromSupplier(() -> response.bufferFactory().wrap(body.getBytes(UTF_8))));
    }

    @ResponseStatus(HttpStatus.CONFLICT)
    private static class ConflictException extends RuntimeException {
    }

    private static void printTestCommands(String baseUrl) {
        System.out.print("""
                
                # 1. 正常完成（200，Filter A 执行 after）
                curl -i {url}/visit
                
                # 2. 直接短路（403，Filter A 执行 after）
                curl -i {url}/blocked
                
                # 3. 发出异常信号（403，Filter A 收到 onError）
                curl -i {url}/denied
                
                # 4. 自定义异常处理（400 + JSON，跳过异常处理器 B）
                curl -i {url}/bad-request
                
                # 5. ResponseStatusException（404）
                curl -i {url}/not-found
                
                # 6. 同步抛出带 @ResponseStatus 的异常（409）
                curl -i {url}/conflict
                
                # 7. 未处理异常（适配层返回 500）
                curl -i {url}/error
                
                # 8. SSE 响应已提交（客户端收到 200 和第一条事件，随后连接中断）
                curl -iN {url}/committed
                """.replace("{url}", baseUrl));
    }
}

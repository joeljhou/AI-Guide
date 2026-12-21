package cn.geekyspace.springreactive.webflux.core;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.HttpHandler;
import org.springframework.http.server.reactive.ReactorHttpHandlerAdapter;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.reactive.CorsWebFilter;
import org.springframework.web.cors.reactive.UrlBasedCorsConfigurationSource;
import org.springframework.web.filter.reactive.UrlHandlerFilter;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import org.springframework.web.server.adapter.WebHttpHandlerBuilder;
import reactor.core.publisher.Mono;
import reactor.netty.http.server.HttpServer;

import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Filters（过滤器）
 *
 * <p>对比正常放行、改写请求和短路响应，观察 HTTP 状态码与完成信号的关系。
 *
 * @see <a href="https://docs.spring.io/spring-framework/reference/web/webflux/reactive-spring.html#webflux-filters">官方文档</a>
 */
@Slf4j
public class Lesson6Filters {

    // 基础配置
    private static final String HOST = "127.0.0.1";
    private static final int PORT = 8086;
    private static final String ALLOWED_ORIGIN = "https://geekyspace.cn";

    public static void main(String[] args) {
        // A. 按注册顺序执行：跨域处理 → 路径规范化 → A → B → WebHandler
        HttpHandler handler = WebHttpHandlerBuilder.webHandler(Lesson6Filters::showRequest)
                .filter(corsFilter(), urlFilter(),    // 先跨域，再规范路径
                        Lesson6Filters::addAppHeader, // 加请求头
                        Lesson6Filters::blockPath)    // 拦截指定
                .build();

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

    // ==================== B. 自定义过滤器与目标处理器 ====================

    // B1. 过滤器 A：将带有 X-App 请求头的新上下文传给后续处理链
    private static Mono<Void> addAppHeader(ServerWebExchange exchange, WebFilterChain chain) {
        log.info("A: before");
        var newExchange = exchange.mutate()
                .request(request -> request.header("X-App", "GeekySpace"))
                .build();

        return chain.filter(newExchange)
                .then(Mono.fromRunnable(() -> log.info("A: after")));
    }

    // B2. 过滤器 B：仅用固定路径演示短路
    private static Mono<Void> blockPath(ServerWebExchange exchange, WebFilterChain chain) {
        log.info("B: before");
        if ("/blocked".equals(exchange.getRequest().getPath().value())) {
            var response = exchange.getResponse();
            response.setStatusCode(HttpStatus.FORBIDDEN);
            // 跳过 WebHandler 和 B 的 then，响应正常完成后仍会触发 A 的 then。
            return response.setComplete();
        }

        return chain.filter(exchange)
                .then(Mono.fromRunnable(() -> log.info("B: after")));
    }

    // B3. WebHandler：回显经过过滤器处理后的路径和请求头
    private static Mono<Void> showRequest(ServerWebExchange exchange) {
        log.info("WebHandler");
        var request = exchange.getRequest();
        var response = exchange.getResponse();
        String body = """
                path: %s
                app: %s
                """.formatted(request.getPath().value(), request.getHeaders().getFirst("X-App"));

        response.getHeaders().setContentType(new MediaType(MediaType.TEXT_PLAIN, UTF_8));
        return response.writeWith(Mono.just(response.bufferFactory().wrap(body.getBytes(UTF_8))));
    }

    // ==================== C. 内置过滤器 ====================

    // C1. 合法预检和被拒绝的跨域请求都不会到达过滤器 A
    private static WebFilter corsFilter() {
        var config = new CorsConfiguration();
        config.setAllowedOrigins(List.of(ALLOWED_ORIGIN));
        config.setAllowedMethods(List.of("GET", "POST"));
        config.setAllowedHeaders(List.of("*"));

        var source = new UrlBasedCorsConfigurationSource();
        source.registerCorsConfiguration("/**", config);
        return new CorsWebFilter(source);
    }

    // C2. 去掉路径末尾的斜杠：客户端重定向与服务端改写
    private static WebFilter urlFilter() {
        return UrlHandlerFilter
                // /blog/** 路径：客户端重定向
                .trailingSlashHandler("/blog/**")
                .redirect(HttpStatus.PERMANENT_REDIRECT)
                // /admin/** 路径：服务端内部改写请求
                .trailingSlashHandler("/admin/**")
                .mutateRequest()
                .build();
    }

    // D. 打印分步测试命令
    private static void printTestCommands(String baseUrl) {
        System.out.print("""
                
                # 1. 正常放行（A before → B before → WebHandler → B after → A after）
                curl -i {url}/visit
                
                # 2. B 短路（403，A before → B before → A after）
                curl -i {url}/blocked
                
                # 3. 跨域实际请求（观察 Access-Control-Allow-Origin）
                curl -i {url}/visit -H 'Origin: {origin}'
                
                # 4. 跨域预检（允许 POST，不进入 A）
                curl -i -X OPTIONS {url}/visit -H 'Origin: {origin}' -H 'Access-Control-Request-Method: POST'
                
                # 5. 跨域拒绝（403，对比第 2 步，不进入 A）
                curl -i {url}/visit -H 'Origin: https://example.org'
                
                # 6. 重定向（308，观察 Location）
                curl -i {url}/blog/post/
                
                # 7. 内部改写（200，path: /admin/users）
                curl -i {url}/admin/users/
                """.replace("{url}", baseUrl).replace("{origin}", ALLOWED_ORIGIN));
    }
}

package cn.geekyspace.springreactive.webflux.core;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.HttpHandler;
import org.springframework.http.server.reactive.ReactorHttpHandlerAdapter;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import org.springframework.web.server.adapter.WebHttpHandlerBuilder;
import reactor.core.publisher.Mono;
import reactor.netty.http.server.HttpServer;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Form Data（表单数据）
 *
 * <p>比较过滤器和处理器两次调用 {@link ServerWebExchange#getFormData()} 的结果，观察多值字段和解析缓存。
 *
 * @see <a href="https://docs.spring.io/spring-framework/reference/web/webflux/reactive-spring.html#webflux-form-data">官方文档</a>
 */
@Slf4j
public class Lesson3FormData {

    // 基础配置
    private static final String HOST = "127.0.0.1";
    private static final int PORT = 8083;
    private static final String FILTER_FORM = "filterForm";

    public static void main(String[] args) {
        // A. 构建 HTTP 处理器：请求先经过 WebFilter，再到达 WebHandler
        HttpHandler handler = WebHttpHandlerBuilder.webHandler(Lesson3FormData::showForm)
                .filter(Lesson3FormData::readFormInFilter)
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

    // ==================== B. 表单解析与缓存 ====================

    // B1. WebFilter：首次读取表单，触发请求体解析。
    private static Mono<Void> readFormInFilter(ServerWebExchange exchange, WebFilterChain chain) {
        return exchange.getFormData().flatMap(form -> {
            log.debug("WebFilter 读取表单，字段数={}", form.size());

            // 保存对象引用，仅用于验证缓存，不负责缓存。
            exchange.getAttributes().put(FILTER_FORM, form);

            // 表单读取完成后，继续执行后续处理链。
            return chain.filter(exchange);
        });
    }

    // B2. WebHandler：再次读取表单，直接复用缓存结果。
    private static Mono<Void> showForm(ServerWebExchange exchange) {
        return exchange.getFormData().flatMap(form -> {
            // URL 查询参数与表单请求体是两份独立的数据。
            var query = exchange.getRequest().getQueryParams();

            // 比较两次读取的对象引用，空 Map 不参与缓存验证。
            var sameInstance = form.isEmpty() ? "n/a" : exchange.getAttribute(FILTER_FORM) == form;

            log.debug("WebHandler 再次读取表单，sameInstance={}", sameInstance);

            String body = String.join("\n",
                    "query: " + query,
                    "form: " + form,
                    "name: " + form.getFirst("name"), // 获取字段的第一个值
                    "age: " + form.getFirst("age"),
                    "skills: " + form.get("skills"), // 获取字段的所有值
                    "sameInstance: " + sameInstance
            ) + "\n";
            return writeText(exchange, body);
        });
    }

    // C. 写入 UTF-8 纯文本响应
    private static Mono<Void> writeText(ServerWebExchange exchange, String body) {
        var response = exchange.getResponse();
        response.getHeaders().setContentType(new MediaType(MediaType.TEXT_PLAIN, UTF_8));
        return response.writeWith(Mono.just(response.bufferFactory().wrap(body.getBytes(UTF_8))));
    }

    // D. 打印分步测试命令
    private static void printTestCommands(String baseUrl) {
        String curl = "curl -i '" + baseUrl + "/form?name=QueryJoel'"
                + " -d 'name=Joel+Chen&age=28&skills=Java&skills=C%2B%2B'";

        System.out.print("""
                
                # 1. 表单解析（skills: [Java, C++]，sameInstance: true）
                {curl} -H 'Content-Type: application/x-www-form-urlencoded'
                
                # 2. 仅改变 Content-Type（form: {}，查询参数仍然可读）
                {curl} -H 'Content-Type: text/plain'
                """.replace("{curl}", curl));
    }
}

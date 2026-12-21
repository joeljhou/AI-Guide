package cn.geekyspace.springreactive.webflux.core;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerCodecConfigurer;
import org.springframework.http.server.reactive.HttpHandler;
import org.springframework.http.server.reactive.ReactorHttpHandlerAdapter;
import org.springframework.web.server.*;
import org.springframework.web.server.adapter.ForwardedHeaderTransformer;
import org.springframework.web.server.adapter.WebHttpHandlerBuilder;
import org.springframework.web.server.i18n.AcceptHeaderLocaleContextResolver;
import org.springframework.web.server.i18n.LocaleContextResolver;
import org.springframework.web.server.session.CookieWebSessionIdResolver;
import org.springframework.web.server.session.DefaultWebSessionManager;
import org.springframework.web.server.session.WebSessionManager;
import reactor.core.publisher.Mono;
import reactor.netty.http.server.HttpServer;

import java.util.Locale;
import java.util.Objects;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Special Bean Types（特殊 Bean 类型）
 *
 * <p>通过访客登记接口 {@code POST /visit}，理解七类特殊 Bean 的职责、注册方式及协作机制。
 *
 * @see <a href="https://docs.spring.io/spring-framework/reference/web/webflux/reactive-spring.html#webflux-web-handler-api-special-beans">官方文档</a>
 */
@Slf4j
public class Lesson2SpecialBeanTypes {

    // 基础配置
    private static final String HOST = "127.0.0.1";
    private static final int PORT = 8082;
    private static final Locale DEFAULT_LOCALE = Locale.SIMPLIFIED_CHINESE;

    public static void main(String[] args) {
        // 任选一种注册方式，比较同一组组件如何组成请求处理链。
        autoDiscoverBeans();
        // registerComponents();
    }

    // A1. Spring 容器按类型或固定名称自动发现 Bean
    private static void autoDiscoverBeans() {
        try (var context = new AnnotationConfigApplicationContext(Beans.class)) {
            HttpHandler handler = WebHttpHandlerBuilder.applicationContext(context).build();
            startReactorNetty(handler);
        }
    }

    // A2. 手动注册组件，过滤器按传入顺序执行
    private static void registerComponents() {
        var beans = new Beans();

        HttpHandler handler = WebHttpHandlerBuilder
                // 核心请求处理链
                .webHandler(beans.webHandler())
                .filter(beans.requestIdFilter(), beans.formFilter())
                .exceptionHandler(beans.webExceptionHandler())

                // Web 基础设施
                .sessionManager(beans.webSessionManager())
                .codecConfigurer(beans.serverCodecConfigurer())
                .localeContextResolver(beans.localeContextResolver())
                .forwardedHeaderTransformer(beans.forwardedHeaderTransformer())
                .build();

        startReactorNetty(handler);
    }

    // A3. 两种注册方式共用相同的服务器配置
    private static void startReactorNetty(HttpHandler handler) {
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

    // ==================== B. 特殊 Bean 类型 ====================

    // 显式注册到独立的 Spring 容器，不参与常规组件扫描。
    static class Beans {

        // -------------------- 核心请求处理链 --------------------

        // B1. WebHandler：核心请求处理
        @Bean
        WebHandler webHandler() {
            return Lesson2SpecialBeanTypes::visit;
        }

        // B2. WebFilter：请求追踪
        @Bean
        @Order(10)
        WebFilter requestIdFilter() {
            return (exchange, chain) -> {
                var request = exchange.getRequest();
                var response = exchange.getResponse();
                String requestId = request.getId();

                // 将请求 ID 写入响应头。
                response.getHeaders().set("X-Request-Id", requestId);

                // 响应提交前记录请求信息及最终状态码。
                response.beforeCommit(() -> Mono.fromRunnable(() -> {
                    var status = Objects.requireNonNullElse(response.getStatusCode(), HttpStatus.OK);
                    log.info("requestId={} method={} path={} status={}",
                            requestId, request.getMethod(), request.getPath().value(), status.value());
                }));

                return chain.filter(exchange);
            };
        }

        // B3. WebFilter：表单类型校验
        @Bean
        @Order(20)
        WebFilter formFilter() {
            return (exchange, chain) -> {
                var contentType = exchange.getRequest().getHeaders().getContentType();

                // 访客登记接口仅接受 URL 编码的表单数据。
                if (isVisitRequest(exchange)
                        && !MediaType.APPLICATION_FORM_URLENCODED.equalsTypeAndSubtype(contentType)) {
                    return Mono.error(new ResponseStatusException(HttpStatus.UNSUPPORTED_MEDIA_TYPE));
                }

                return chain.filter(exchange);
            };
        }

        // B4. WebExceptionHandler：统一异常处理
        @Bean
        WebExceptionHandler webExceptionHandler() {
            return (exchange, error) -> {
                var response = exchange.getResponse();

                // 将已知异常映射为 HTTP 状态码。
                var status = switch (error) {
                    case ResponseStatusException ex -> ex.getStatusCode();
                    case DataBufferLimitException ignored -> HttpStatusCode.valueOf(413);
                    default -> null;
                };

                // 完成响应表示异常已处理，否则继续传播。
                return status != null && response.setStatusCode(status)
                        ? response.setComplete()
                        : Mono.error(error);
            };
        }

        // -------------------- Web 基础设施 --------------------

        // B5. WebSessionManager：会话管理
        @Bean
        WebSessionManager webSessionManager() {
            var resolver = new CookieWebSessionIdResolver();
            resolver.setCookieName("GEEKY_SPACE_SESSION"); // 自定义会话 Cookie

            var manager = new DefaultWebSessionManager();
            manager.setSessionIdResolver(resolver);
            return manager;
        }

        // B6. ServerCodecConfigurer：编解码配置
        @Bean
        ServerCodecConfigurer serverCodecConfigurer() {
            var codecs = ServerCodecConfigurer.create();
            codecs.defaultCodecs().maxInMemorySize(1024); // 内存缓冲上限：1 KiB
            return codecs;
        }

        // B7. LocaleContextResolver：语言环境解析
        @Bean
        LocaleContextResolver localeContextResolver() {
            var resolver = new AcceptHeaderLocaleContextResolver();
            resolver.setDefaultLocale(DEFAULT_LOCALE); // 默认语言：zh-CN
            return resolver;
        }

        // B8. ForwardedHeaderTransformer：转发头处理
        @Bean
        ForwardedHeaderTransformer forwardedHeaderTransformer() {
            // 创建 ServerWebExchange 前，根据转发头转换请求信息。
            // 生产环境应由可信代理清理并重新设置转发头。
            return new ForwardedHeaderTransformer();
        }
    }

    // ==================== C. 请求处理 ====================

    // C1. 访客登记
    private static Mono<Void> visit(ServerWebExchange exchange) {
        if (!isVisitRequest(exchange)) {
            return Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND));
        }

        return exchange.getFormData() // ① 读取表单（ServerCodecConfigurer）

                // ② 提取并校验 name
                .mapNotNull(form -> form.getFirst("name"))
                .filter(name -> !name.isBlank())
                .switchIfEmpty(Mono.error(new ResponseStatusException(HttpStatus.BAD_REQUEST)))

                // ③ 获取会话并构建响应（WebSessionManager）
                .flatMap(name -> exchange.getSession()
                        .map(session -> buildResponse(exchange, session, name)))

                // ④ 写入 HTTP 响应
                .flatMap(body -> writeText(exchange, body));
    }

    // C2. 构建响应内容
    private static String buildResponse(ServerWebExchange exchange, WebSession session, String name) {
        // WebSessionManager：保存当前访客，返回上一次保存的访客。
        var previousName = session.getAttributes().put("name", name);

        // LocaleContextResolver：获取客户端语言环境。
        var locale = Objects.requireNonNullElse(exchange.getLocaleContext().getLocale(), DEFAULT_LOCALE);

        return String.join("\n",
                "uri: " + exchange.getRequest().getURI(),
                "locale: " + locale.toLanguageTag(),
                "name: " + name,
                "previousName: " + Objects.toString(previousName, "(none)"),
                "message: " + welcomeMessage(locale, name, previousName != null)
        ) + "\n";
    }

    // C3. 校验请求方法及路径
    private static boolean isVisitRequest(ServerWebExchange exchange) {
        var request = exchange.getRequest();
        return HttpMethod.POST.equals(request.getMethod())
                && "/visit".equals(request.getPath().pathWithinApplication().value());
    }

    // C4. 根据语言环境及访问状态生成欢迎语
    private static String welcomeMessage(Locale locale, String name, boolean returning) {
        String template = switch (locale.getLanguage()) {
            case "zh" -> returning ? "欢迎回来，%s！" : "欢迎访问，%s！";
            default -> returning ? "Welcome back, %s!" : "Welcome, %s!";
        };
        return template.formatted(name);
    }

    // C5. 写入 UTF-8 纯文本响应
    private static Mono<Void> writeText(ServerWebExchange exchange, String body) {
        var response = exchange.getResponse();
        response.getHeaders().setContentType(new MediaType(MediaType.TEXT_PLAIN, UTF_8));
        return response.writeWith(Mono.just(response.bufferFactory().wrap(body.getBytes(UTF_8))));
    }

    // ==================== D. 分步测试 ====================

    private static void printTestCommands(String baseUrl) {
        System.out.print("""
                
                # 1. WebHandler + WebFilter：正常请求与请求追踪（200，X-Request-Id）
                curl -i -d 'name=Joel' {baseUrl}/visit
                
                # 2. WebSessionManager：创建会话（Set-Cookie）
                curl -i -c geekyspace.cookies -d 'name=Ada' {baseUrl}/visit
                
                # 3. WebSessionManager：恢复会话（previousName: Ada）
                curl -i -d 'name=Joel' {baseUrl}/visit -b geekyspace.cookies
                
                # 4. LocaleContextResolver：语言环境解析（en-US）
                curl -i -d 'name=Joel' {baseUrl}/visit -H 'Accept-Language: en-US'
                
                # 5. ForwardedHeaderTransformer：转换请求 URI（https://geekyspace.cn/visit）
                curl -i -d 'name=Joel' {baseUrl}/visit -H 'Forwarded: proto=https;host=geekyspace.cn'
                
                # 6. ServerCodecConfigurer：包含 name= 在内，1024 字节返回 200，1025 字节返回 413
                curl -i -d "name=$(printf '%01019d' 0)" {baseUrl}/visit
                curl -i -d "name=$(printf '%01020d' 0)" {baseUrl}/visit
                
                # 7. WebFilter：请求类型校验失败（415）
                curl -i -H 'Content-Type: application/json' -d '{"name":"Joel"}' {baseUrl}/visit
                
                # 8. WebExceptionHandler：参数为空或缺失（400）
                curl -i -d 'name=' {baseUrl}/visit
                curl -i -d 'age=28' {baseUrl}/visit
                
                # 9. WebExceptionHandler：未知路径（404）
                curl -i -d 'name=Joel' {baseUrl}/unknown
                
                # 查看与清理本次测试的 Cookie 文件
                cat geekyspace.cookies
                rm -f geekyspace.cookies
                """.replace("{baseUrl}", baseUrl));
    }
}

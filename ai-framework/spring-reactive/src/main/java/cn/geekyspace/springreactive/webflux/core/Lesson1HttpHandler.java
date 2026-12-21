package cn.geekyspace.springreactive.webflux.core;

import lombok.extern.slf4j.Slf4j;
import org.apache.catalina.LifecycleException;
import org.apache.catalina.startup.Tomcat;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.HttpHandler;
import org.springframework.http.server.reactive.JettyCoreHttpHandlerAdapter;
import org.springframework.http.server.reactive.ReactorHttpHandlerAdapter;
import org.springframework.http.server.reactive.TomcatHttpHandlerAdapter;
import org.springframework.util.FileSystemUtils;
import org.springframework.web.reactive.config.DelegatingWebFluxConfiguration;
import org.springframework.web.server.adapter.WebHttpHandlerBuilder;
import reactor.core.publisher.Mono;
import reactor.netty.http.server.HttpServer;

import java.io.File;
import java.nio.file.Files;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * HttpHandler（HTTP 请求处理器）
 *
 * <p>观察同一个 {@link HttpHandler} 如何通过适配器接入三种 HTTP 服务器：
 * <ul>
 *     <li>{@link ReactorHttpHandlerAdapter}：通过 Reactor Netty 的 {@code HttpServer.handle(...)} 接入。</li>
 *     <li>{@link TomcatHttpHandlerAdapter}：注册为 Tomcat 的异步 Servlet。</li>
 *     <li>{@link JettyCoreHttpHandlerAdapter}：注册为 Jetty Core 的原生 Handler。</li>
 * </ul>
 *
 * @see <a href="https://docs.spring.io/spring-framework/reference/web/webflux/reactive-spring.html#webflux-httphandler">官方文档</a>
 */
@Slf4j
public class Lesson1HttpHandler {

    // 基础配置
    private static final String HOST = "127.0.0.1";
    private static final int NETTY_PORT = 8079;
    private static final int TOMCAT_PORT = 8080;
    private static final int JETTY_PORT = 8081;

    public static void main(String[] args) throws Exception {
        // 也可以换成 plainTextHandler()，直接写入响应。
        HttpHandler handler = springHandler();

        // 同一个处理器通过不同的适配器接入三种服务器。
        startReactorNetty(handler);
        startTomcat(handler);
        startJetty(handler).join();
    }

    // A1. 由 WebFlux 将请求分发给注解控制器
    private static HttpHandler springHandler() {
        var context = new AnnotationConfigApplicationContext(
                DelegatingWebFluxConfiguration.class, HelloController.class);
        context.registerShutdownHook();
        return WebHttpHandlerBuilder.applicationContext(context).build();
    }

    // A2. 直接写入纯文本响应，无需 Spring 容器
    private static HttpHandler plainTextHandler() {
        return (request, response) -> {
            response.getHeaders().setContentType(new MediaType(MediaType.TEXT_PLAIN, UTF_8));
            var body = response.bufferFactory().wrap("Hello world".getBytes(UTF_8));
            return response.writeWith(Mono.just(body));
        };
    }

    // B1. Reactor Netty：通过 handle 接入适配器
    private static void startReactorNetty(HttpHandler handler) {
        var netty = HttpServer.create().host(HOST).port(NETTY_PORT)
                .handle(new ReactorHttpHandlerAdapter(handler))
                .bindNow();
        Runtime.getRuntime().addShutdownHook(new Thread(netty::disposeNow));
        printServerInfo("1. Reactor Netty", netty.port());
    }

    // B2. Tomcat：将适配器注册为支持异步处理的 Servlet
    private static void startTomcat(HttpHandler handler) throws Exception {
        var tomcat = new Tomcat();
        var base = Files.createTempDirectory("webflux-tomcat-").toFile();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> stopTomcat(tomcat, base)));
        tomcat.setBaseDir(base.getAbsolutePath());

        var root = tomcat.addContext("", base.getAbsolutePath());
        Tomcat.addServlet(root, "main", new TomcatHttpHandlerAdapter(handler)).setAsyncSupported(true);
        root.addServletMappingDecoded("/", "main");

        // 先设置端口，再创建默认连接器
        tomcat.setPort(TOMCAT_PORT);
        var tomcatConnector = tomcat.getConnector();
        tomcatConnector.setProperty("address", HOST);
        tomcatConnector.setThrowOnFailure(true);
        tomcat.start();
        printServerInfo("2. Tomcat", tomcatConnector.getLocalPort());
    }

    // B3. Jetty：直接将适配器设为原生 Handler
    private static Server startJetty(HttpHandler handler) throws Exception {
        var jetty = new Server();
        jetty.setHandler(new JettyCoreHttpHandlerAdapter(handler));
        var jettyConnector = new ServerConnector(jetty);
        jettyConnector.setHost(HOST);
        jettyConnector.setPort(JETTY_PORT);
        jetty.addConnector(jettyConnector);
        jetty.setStopAtShutdown(true);
        jetty.start();
        printServerInfo("3. Jetty", jettyConnector.getLocalPort());
        return jetty;
    }

    // C. 关闭 Tomcat 并清理临时目录
    private static void stopTomcat(Tomcat server, File base) {
        try {
            // ① 停止服务器，即使 stop() 抛异常也执行 destroy()。
            try {
                server.stop();
            } finally {
                server.destroy();
            }
        } catch (LifecycleException ex) {
            log.error("关闭 Tomcat 失败", ex);
        } finally {
            // ② 清理临时工作目录。
            FileSystemUtils.deleteRecursively(base);
        }
    }

    // D. 打印各服务器的测试命令
    private static void printServerInfo(String title, int port) {
        String baseUrl = "http://" + HOST + ":" + port;
        System.out.printf("""
                
                # %s（对比三个服务器的响应）
                curl -i %s/hello/mono
                """, title, baseUrl);
    }
}

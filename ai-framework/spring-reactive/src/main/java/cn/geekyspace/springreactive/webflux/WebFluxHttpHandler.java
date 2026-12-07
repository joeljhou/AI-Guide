package cn.geekyspace.springreactive.webflux;

import cn.geekyspace.springreactive.webflux.controller.HelloController;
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
 * <a href="https://docs.spring.io/spring-framework/reference/web/webflux/reactive-spring.html#webflux-httphandler">Spring WebFlux HttpHandler</a>
 * <p>
 * 直接运行 main，观察同一个 {@link HttpHandler} 如何通过适配器接入三种 HTTP 服务器：
 * <ul>
 *     <li>{@link ReactorHttpHandlerAdapter}：通过 Reactor Netty 的 {@code HttpServer.handle(...)} 接入。</li>
 *     <li>{@link TomcatHttpHandlerAdapter}：注册为 Tomcat 的异步 Servlet。</li>
 *     <li>{@link JettyCoreHttpHandlerAdapter}：注册为 Jetty Core 的原生 Handler。</li>
 * </ul>
 */
public class WebFluxHttpHandler {

    private static final String HOST = "127.0.0.1";

    public static void main(String[] args) throws Exception {
        // ① 构建 HttpHandler
        HttpHandler handler = createHttpHandler(true);

        // ② 依次启动服务器
        startReactorNetty(handler, 8080);
        startTomcat(handler, 8081);
        startJetty(handler, 8082).join();
    }


    private static HttpHandler createHttpHandler(Boolean useSpringContext) {
        // ① 手写处理器，直接写入响应 "Hello world"。
        if (!useSpringContext) {
            return (request, response) -> {
                response.getHeaders().setContentType(new MediaType(MediaType.TEXT_PLAIN, UTF_8));
                var body = response.bufferFactory().wrap("Hello world".getBytes(UTF_8));
                return response.writeWith(Mono.just(body));
            };
        }

        // ② Spring 注解控制器，由 WebFlux 分发请求。
        var context = new AnnotationConfigApplicationContext();
        context.register(DelegatingWebFluxConfiguration.class, HelloController.class); // 注册 WebFlux 配置类和控制器
        context.refresh();              // 刷新上下文，初始化 Spring Bean
        context.registerShutdownHook(); // JVM 退出时关闭 Spring 上下文
        return WebHttpHandlerBuilder.applicationContext(context).build();
    }

    // 1. Reactor Netty
    private static void startReactorNetty(HttpHandler handler, int port) {
        ReactorHttpHandlerAdapter adapter = new ReactorHttpHandlerAdapter(handler);

        // ① 通过 Netty 适配器接入 HttpHandler，绑定监听地址和端口。
        var server = HttpServer.create()
                .host(HOST)
                .port(port)
                .handle(adapter)
                .bindNow();

        // ② JVM 退出时释放服务器资源。
        Runtime.getRuntime().addShutdownHook(new Thread(server::disposeNow));
        chapter("1. Reactor Netty", port);
    }

    // 2. Tomcat
    private static void startTomcat(HttpHandler handler, int port) throws Exception {
        TomcatHttpHandlerAdapter servlet = new TomcatHttpHandlerAdapter(handler);

        // ① 创建 Tomcat 和独立临时目录，JVM 退出时关闭服务并清理目录。
        var server = new Tomcat();
        var base = Files.createTempDirectory("webflux-tomcat-").toFile();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> stopTomcat(server, base)));
        server.setBaseDir(base.getAbsolutePath());

        // ② 创建根应用，将适配器注册为默认 Servlet，并启用异步处理。
        var rootContext = server.addContext("", base.getAbsolutePath());
        Tomcat.addServlet(rootContext, "main", servlet).setAsyncSupported(true);
        rootContext.addServletMappingDecoded("/", "main");

        // ③ 先设置端口，再创建默认连接器并绑定监听地址。
        server.setPort(port);                   // 设置端口，Tomcat 会创建默认连接器
        var connector = server.getConnector();  // 获取默认创建的连接器
        connector.setProperty("address", HOST); // 绑定监听地址
        connector.setThrowOnFailure(true);      // 连接器启动失败时抛出异常

        // ④ 启动 Tomcat，打印访问地址。
        server.start();
        chapter("2. Tomcat", port);
    }

    private static void stopTomcat(Tomcat server, File base) {
        try {
            // ① 停止服务器，即使 stop() 抛异常也执行 destroy()。
            try {
                server.stop();
            } finally {
                server.destroy();
            }
        } catch (LifecycleException ex) {
            ex.printStackTrace(System.err);
        } finally {
            // ② 清理临时工作目录。
            FileSystemUtils.deleteRecursively(base);
        }
    }

    // 3. Jetty
    private static Server startJetty(HttpHandler handler, int port) throws Exception {
        JettyCoreHttpHandlerAdapter adapter = new JettyCoreHttpHandlerAdapter(handler);

        // ① 通过 Jetty Core 适配器接入 HttpHandler。
        var server = new Server();
        server.setHandler(adapter);

        // ② 配置连接器的监听地址和端口。
        var connector = new ServerConnector(server);
        connector.setHost(HOST);
        connector.setPort(port);
        server.addConnector(connector);

        // ③ 启用 JVM 退出时自动停止，返回服务器供 main 调用 join()。
        server.setStopAtShutdown(true);
        server.start();
        chapter("3. Jetty", port);
        return server;
    }

    private static void chapter(String title, int port) {
        System.out.println("\n========== " + title + " ==========");
        System.out.printf("访问 http://%s:%d/hello/mono%n", HOST, port);
    }
}

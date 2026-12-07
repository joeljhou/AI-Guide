package cn.geekyspace.springreactive.webflux.controller;

import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;

@RestController
@RequestMapping("/hello")
public class HelloController {

    // 返回单个值
    @GetMapping("/mono")
    public Mono<String> mono() {
        return Mono.just("Hello WebFlux Mono");
    }

    // 返回多个值
    @GetMapping("/flux")
    public Flux<Integer> flux() {
        return Flux.range(1, 5);
    }

    // 每秒推送一个值（流式输出）
    @GetMapping(value = "/stream", produces = "text/event-stream")
    public Flux<String> stream() {
        return Flux.interval(Duration.ofSeconds(1))
                .map(i -> "第 " + i + " 秒")
                .take(5);
    }

    // 学会常用操作符
    @GetMapping("/operators")
    public Flux<String> operators() {
        return Flux.just("apple", "banana", "cherry", "date")
                .filter(s -> s.length() > 4)   // 过滤
                .map(String::toUpperCase)            // 转换
                .doOnNext(s -> System.out.println("处理：" + s))  // 调试用，不改变数据
                .concatWith(Mono.just("END"));  // 追加
    }

}
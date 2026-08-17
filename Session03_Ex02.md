1. Phân tích đoạn mã ban đầu

Đoạn Controller được cung cấp:

@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(@RequestParam String message) {
    return chatModel.stream(new Prompt(message))
            .map(response -> response.getResult().getOutput().getText());
}

Nhìn qua, đoạn code dường như đã sử dụng Reactive Programming vì phương thức trả về Flux<String> và chatModel.stream(...) cũng trả dữ liệu theo luồng.

Spring AI thực sự hỗ trợ streaming thông qua Reactive Streams. Theo tài liệu Spring AI hiện tại, StreamingChatModel.stream(Prompt) trả về một Flux<ChatResponse>, nghĩa là mỗi phần phản hồi do model sinh ra có thể được phát xuống subscriber ngay khi nó xuất hiện.

Tuy nhiên:

Flux<String> không đồng nghĩa với việc endpoint đã được khai báo là một Server-Sent Events endpoint.

Lỗi quan trọng nhất của đoạn code là thiếu khai báo:

produces = MediaType.TEXT_EVENT_STREAM_VALUE

Endpoint đúng phải khai báo ví dụ:

@GetMapping(
    value = "/api/v1/ai/stream",
    produces = MediaType.TEXT_EVENT_STREAM_VALUE
)

Spring Framework xác nhận rằng khi sử dụng dữ liệu SSE mà không bọc trong ServerSentEvent, media type text/event-stream phải được client yêu cầu hoặc được khai báo thông qua thuộc tính produces của mapping.

Vì vậy endpoint hiện tại về mặt HTTP chưa mô tả rõ rằng response là SSE.

2. Các lỗi và rủi ro trong mã nguồn
2.1. Lỗi cốt lõi: Không khai báo text/event-stream

Mã hiện tại:

@GetMapping("/api/v1/ai/stream")

nên được thay bằng:

@GetMapping(
    value = "/api/v1/ai/stream",
    produces = MediaType.TEXT_EVENT_STREAM_VALUE
)

SSE sử dụng MIME type:

text/event-stream

Media type này cho Spring biết rằng response là một luồng sự kiện kéo dài và các phần tử cần được gửi cho client theo dạng SSE thay vì xử lý như một response REST thông thường.

Spring WebFlux vốn hỗ trợ non-blocking I/O và Reactive Streams. Khi controller trả Flux, từng phần tử có thể được xử lý khi chúng xuất hiện thay vì bắt buộc phải chờ toàn bộ collection hoàn thành.

2.2. Flux<String> chưa thể hiện rõ cấu trúc SSE

Có thể viết:

Flux<String>

và khai báo:

produces = MediaType.TEXT_EVENT_STREAM_VALUE

Spring sẽ xử lý các chuỗi như dữ liệu SSE.

Tuy nhiên cách rõ ràng và an toàn hơn là trả:

Flux<ServerSentEvent<String>>

Ví dụ:

ServerSentEvent.builder(text)
        .event("message")
        .build();

Khi đó code thể hiện trực tiếp rằng mỗi phần tử trong Flux là một SSE event.

Spring Framework cũng liệt kê Flux<ServerSentEvent<?>> là kiểu return value dành riêng cho việc phát Server-Sent Events.

2.3. Có nguy cơ chunk null hoặc rỗng

Đoạn:

response.getResult().getOutput().getText()

giả định rằng mọi ChatResponse đều chứa:

result
  -> output
      -> text

Nhưng trong quá trình streaming, một số chunk có thể không chứa text hữu ích hoặc có nội dung rỗng tùy model/provider.

Spring AI cho biết streaming model phát một chuỗi ChatResponse, tức mỗi response là một phần của quá trình sinh kết quả chứ không nhất thiết phải là một câu trả lời hoàn chỉnh.

Do đó không nên map một cách mù quáng:

.map(response -> response.getResult().getOutput().getText())

mà nên kiểm tra dữ liệu trước khi emit.

Ví dụ:

.handle((response, sink) -> {
    if (response != null
            && response.getResult() != null
            && response.getResult().getOutput() != null) {

        String text = response.getResult().getOutput().getText();

        if (text != null && !text.isEmpty()) {
            sink.next(text);
        }
    }
})

Như vậy các chunk rỗng sẽ không tạo ra SSE event vô nghĩa.

3. Cơ chế hoạt động của SSE

Server-Sent Events là cơ chế trong đó:

Client
  |
  | HTTP GET
  v
Server
  |
  | giữ HTTP connection mở
  |
  | data: Xin
  |
  | data: chào
  |
  | data: bạn
  |
  | ...
  v
Client

Khác với REST thông thường:

Request
   ↓

Server xử lý toàn bộ
   ↓
20 giây

Response hoàn chỉnh
   ↓

Client

SSE cho phép:

Request
   ↓

LLM sinh chunk 1
   ↓
Server gửi chunk 1
   ↓
Client hiển thị

LLM sinh chunk 2
   ↓
Server gửi chunk 2
   ↓
Client hiển thị

LLM sinh chunk 3
   ↓
Server gửi chunk 3

Client không cần chờ model hoàn thành toàn bộ câu trả lời.

4. Định dạng dữ liệu SSE

Dữ liệu SSE truyền qua HTTP có dạng:

data: Xin

data: chào

data: bạn



Mỗi event kết thúc bằng hai ký tự xuống dòng.

Một event đầy đủ cũng có thể có:

id: 1
event: message
data: Xin chào



Tiếp theo:

id: 2
event: message
data: tôi là chatbot



Khi sử dụng:

ServerSentEvent.builder(...)

Spring đảm nhận việc encode event thành định dạng SSE phù hợp, vì vậy lập trình viên không cần tự nối chuỗi:

"data: " + text + "\n\n"
5. Cơ chế WebFlux xử lý stream

Luồng xử lý có thể mô tả như sau:

Client
   |
   | GET /api/v1/ai/stream
   v
Controller
   |
   v
chatModel.stream(prompt)
   |
   v
Flux<ChatResponse>
   |
   | chunk 1
   | chunk 2
   | chunk 3
   | ...
   v
map / handle
   |
   v
Flux<ServerSentEvent<String>>
   |
   v
WebFlux HttpMessageWriter
   |
   v
HTTP text/event-stream
   |
   v
Client

WebFlux được thiết kế dựa trên Reactive Streams và hỗ trợ non-blocking request processing. Flux đại diện cho publisher có thể phát 0..N phần tử.

Khi model sinh:

"Quy"

Flux có thể phát chunk đó.

Sau đó model sinh:

" trình"

Flux phát tiếp.

Tiếp theo:

" thông"

và:

" quan"

Client có thể lần lượt nhận:

Quy
Quy trình
Quy trình thông
Quy trình thông quan

thay vì phải đợi toàn bộ câu:

Quy trình thông quan...

được sinh xong.

6. Tại sao code ban đầu có thể tạo cảm giác blocking?

Code:

@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(...)

có Reactive Publisher nhưng chưa xác lập giao thức SSE.

Điều cần phân biệt là:

Reactive stream

và:

SSE stream

không hoàn toàn là cùng một khái niệm.

Flux là abstraction phía Java/Reactor.

Trong khi:

text/event-stream

là cách response được biểu diễn và truyền trên HTTP cho client dưới giao thức SSE.

Theo tài liệu Spring Framework, các phần tử của Flux có thể được xử lý tuần tự thay vì giữ toàn bộ trong bộ nhớ; với các media type mang tính streaming, dữ liệu có thể được ghi và flush theo từng phần tử. Riêng SSE, Spring yêu cầu text/event-stream được request hoặc khai báo trong mapping.

Do đó:

Flux<String>

mà không xác định media type SSE là một cấu hình thiếu quan trọng.

Cũng cần lưu ý rằng không nên khẳng định thiếu produces luôn luôn khiến WebFlux gom toàn bộ Flux thành một response duy nhất. WebFlux có khả năng stream nhiều kiểu Flux; vấn đề ở đây là endpoint chưa được định nghĩa đúng chuẩn SSE và việc flush/buffering còn phụ thuộc media type, HTTP writer, client và hạ tầng trung gian.

7. Controller hoàn chỉnh sau khi sửa

Một phiên bản rõ ràng và đúng chuẩn SSE có thể viết như sau:

package com.rlogistics.ai.controller;

import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.chat.model.StreamingChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import reactor.core.publisher.Flux;

@RestController
@RequestMapping("/api/v1/ai")
public class AiStreamController {

    private final StreamingChatModel chatModel;

    public AiStreamController(StreamingChatModel chatModel) {
        this.chatModel = chatModel;
    }

    @GetMapping(
            value = "/stream",
            produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public Flux<ServerSentEvent<String>> getStreamResponse(
            @RequestParam String message) {

        Prompt prompt = new Prompt(message);

        return chatModel.stream(prompt)

                // Lấy text từ từng chunk và loại bỏ chunk null/rỗng
                .handle((ChatResponse response, reactor.core.publisher.SynchronousSink<String> sink) -> {

                    if (response == null
                            || response.getResult() == null
                            || response.getResult().getOutput() == null) {
                        return;
                    }

                    String text = response
                            .getResult()
                            .getOutput()
                            .getText();

                    if (text != null && !text.isEmpty()) {
                        sink.next(text);
                    }
                })

                // Chuyển mỗi chunk thành một SSE event
                .map(text -> ServerSentEvent.<String>builder()
                        .event("message")
                        .data(text)
                        .build())

                // Nếu model gặp lỗi khi đang stream
                .onErrorResume(exception ->
                        Flux.just(
                                ServerSentEvent.<String>builder()
                                        .event("error")
                                        .data("Đã xảy ra lỗi khi xử lý yêu cầu.")
                                        .build()
                        )
                );
    }
}

Ở Spring AI hiện tại, StreamingChatModel cung cấp trực tiếp:

Flux<ChatResponse> stream(Prompt prompt);

nên đây là abstraction phù hợp nhất nếu service/controller cần phụ thuộc trực tiếp vào khả năng streaming.

8. Phiên bản ngắn gọn hơn

Nếu chắc chắn provider luôn trả dữ liệu hợp lệ, có thể viết:

@RestController
@RequestMapping("/api/v1/ai")
public class AiStreamController {

    private final StreamingChatModel chatModel;

    public AiStreamController(StreamingChatModel chatModel) {
        this.chatModel = chatModel;
    }

    @GetMapping(
            value = "/stream",
            produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public Flux<ServerSentEvent<String>> getStreamResponse(
            @RequestParam String message) {

        return chatModel.stream(new Prompt(message))
                .map(response ->
                        response.getResult()
                                .getOutput()
                                .getText()
                )
                .filter(text -> text != null && !text.isEmpty())
                .map(text ->
                        ServerSentEvent.<String>builder()
                                .event("message")
                                .data(text)
                                .build()
                );
    }
}

Phiên bản này dễ đọc hơn, nhưng phiên bản trước an toàn hơn trước trường hợp response, result hoặc output bị null.

9. Có thể dùng Flux<String> hay không?

Có.

Phiên bản tối thiểu:

@GetMapping(
        value = "/api/v1/ai/stream",
        produces = MediaType.TEXT_EVENT_STREAM_VALUE
)
public Flux<String> getStreamResponse(@RequestParam String message) {

    return chatModel.stream(new Prompt(message))
            .map(response ->
                    response.getResult()
                            .getOutput()
                            .getText()
            )
            .filter(text -> text != null && !text.isEmpty());
}

Spring Framework cho phép bỏ wrapper ServerSentEvent nếu chỉ cần gửi phần data, miễn là text/event-stream được request hoặc khai báo trên mapping.

Tuy nhiên:

Flux<ServerSentEvent<String>>

được khuyến khích trong bài này vì mục đích SSE thể hiện rõ hơn và cho phép bổ sung:

event
id
retry
comment
data

sau này.

10. Tuyệt đối không được làm những việc sau

Một sai lầm phổ biến là biến stream trở lại thành blocking:

chatModel.stream(prompt)
        .collectList()
        .block();

Sai vì:

Flux
 ↓
collectList()
 ↓
Mono<List<...>>
 ↓
block()
 ↓
CHỜ TOÀN BỘ STREAM HOÀN THÀNH

Khi đó client chắc chắn phải chờ model sinh hết câu trả lời.

Tương tự, không nên:

String result = chatModel.stream(prompt)
        ...
        .collectList()
        .block()
        .toString();

rồi mới:

return result;

Điều đó phá vỡ hoàn toàn reactive pipeline.

11. Dependency WebFlux cũng phải đúng

Ứng dụng cần có WebFlux, ví dụ với Gradle:

dependencies {
    implementation 'org.springframework.boot:spring-boot-starter-webflux'
}

Spring WebFlux là reactive web stack của Spring và được thiết kế cho mô hình non-blocking dựa trên Reactive Streams.

Nếu ứng dụng đang sử dụng hệ thống Servlet/MVC hoặc đưa thêm các thành phần blocking vào giữa pipeline, cần kiểm tra kiến trúc thực tế thay vì chỉ nhìn vào return type của Controller.

12. Client JavaScript kiểm thử SSE

Có thể kiểm tra trực tiếp bằng EventSource:

const source = new EventSource(
    "/api/v1/ai/stream?message=" +
    encodeURIComponent("Quy trình thông quan hàng hóa là gì?")
);

source.addEventListener("message", function (event) {
    console.log(event.data);

    document.getElementById("answer").textContent += event.data;
});

source.addEventListener("error", function (event) {
    console.error("SSE error:", event);
});

Với response đúng chuẩn, browser duy trì kết nối SSE và xử lý các event được server gửi xuống thay vì đợi một response hoàn chỉnh duy nhất.

13. Một nguyên nhân khác: Proxy buffering

Ngay cả khi Controller đã đúng, kiến trúc thực tế có thể là:

Browser
   ↓
Nginx / API Gateway / Reverse Proxy
   ↓
Spring Boot
   ↓
LLM

Nếu proxy được cấu hình buffer response:

Spring phát chunk
      ↓
Proxy giữ lại
      ↓
Proxy giữ lại
      ↓
Proxy giữ lại
      ↓
LLM hoàn thành
      ↓
Proxy gửi tất cả
      ↓
Browser

thì phía client vẫn có cảm giác rằng API bị blocking.

Do đó nếu Controller đã dùng:

produces = MediaType.TEXT_EVENT_STREAM_VALUE

và:

Flux<ServerSentEvent<String>>

nhưng client vẫn nhận toàn bộ sau 20 giây, cần kiểm tra thêm:

Reverse proxy buffering
API Gateway
Load Balancer
Compression middleware
Frontend client
LLM provider có thực sự stream hay không
14. Luồng hoạt động đúng sau khi sửa

Sau khi tối ưu:

Client
   │
   │ GET /api/v1/ai/stream
   │ Accept: text/event-stream
   ▼
AiStreamController
   │
   │ Prompt
   ▼
StreamingChatModel
   │
   │ Flux<ChatResponse>
   │
   ├── chunk "Quy"
   │
   ├── chunk " trình"
   │
   ├── chunk " thông"
   │
   ├── chunk " quan"
   │
   └── ...
          │
          ▼
Flux<ServerSentEvent<String>>
          │
          ▼
Spring WebFlux
          │
          │ Content-Type: text/event-stream
          ▼
Client

Client nhận:

data: Quy

data:  trình

data:  thông

data:  quan



và có thể render ngay thành:

Quy
Quy trình
Quy trình thông
Quy trình thông quan
15. Kết luận

Lỗi cốt lõi của Controller ban đầu không nằm ở việc sử dụng Flux, vì chatModel.stream() của Spring AI thực sự hỗ trợ reactive streaming.

Vấn đề chính là endpoint chưa được khai báo rõ là SSE:

produces = MediaType.TEXT_EVENT_STREAM_VALUE

Ngoài ra, code nên xử lý các chunk rỗng hoặc null, và tốt hơn nên biểu diễn từng chunk bằng:

ServerSentEvent<String>

Controller tối ưu có cấu trúc:

@GetMapping(
    value = "/stream",
    produces = MediaType.TEXT_EVENT_STREAM_VALUE
)
public Flux<ServerSentEvent<String>> getStreamResponse(
        @RequestParam String message) {

    return chatModel.stream(new Prompt(message))
            .handle((response, sink) -> {

                if (response != null
                        && response.getResult() != null
                        && response.getResult().getOutput() != null) {

                    String text =
                            response.getResult()
                                    .getOutput()
                                    .getText();

                    if (text != null && !text.isEmpty()) {
                        sink.next(text);
                    }
                }
            })
            .map(text ->
                    ServerSentEvent.<String>builder()
                            .event("message")
                            .data(text)
                            .build()
            );
}

Như vậy kiến trúc sẽ chuyển từ:

LLM
 ↓
đợi 20 giây
 ↓
toàn bộ response
 ↓
Client

sang:

LLM
 ↓
chunk 1 ─────→ Client
chunk 2 ─────→ Client
chunk 3 ─────→ Client
chunk 4 ─────→ Client
...

đúng với mục tiêu stream nội dung LLM theo thời gian thực bằng Spring WebFlux + Server-Sent Events.
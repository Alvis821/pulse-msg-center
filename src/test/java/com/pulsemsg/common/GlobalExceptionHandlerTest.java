package com.pulsemsg.common;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.resource.NoResourceFoundException;

import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 全局异常处理器真实 HTTP 状态码与 Result.code 一致性单元测试（覆盖 400/404/405/409/415/500）。
 */
class GlobalExceptionHandlerTest {

    private MockMvc mockMvc;

    @RestController
    static class StubController {
        @GetMapping("/stub/404")
        public void notFound() {
            throw new BizException(404, "模板不存在");
        }

        @GetMapping("/stub/no-resource")
        public void noResource() throws NoResourceFoundException {
            throw new NoResourceFoundException(HttpMethod.GET, "/api/missing-path");
        }

        @GetMapping("/stub/409")
        public void conflict() {
            throw new BizException(409, "重复重放冲突");
        }

        @GetMapping("/stub/custom-code")
        public void customCode() {
            throw new BizException(9999, "非标准业务码");
        }

        @GetMapping("/stub/dup-key")
        public void duplicateKey() {
            throw new DuplicateKeyException("Duplicate entry");
        }

        @GetMapping("/stub/illegal-arg")
        public void illegalArg() {
            throw new IllegalArgumentException("非法参数");
        }

        @GetMapping("/stub/require-param")
        public String requireParam(@RequestParam String name) {
            return name;
        }

        @GetMapping("/stub/int-param")
        public Integer intParam(@RequestParam Integer count) {
            return count;
        }

        @PostMapping(value = "/stub/json", consumes = MediaType.APPLICATION_JSON_VALUE)
        public Map<String, Object> acceptJson(@RequestBody Map<String, Object> body) {
            return body;
        }

        @GetMapping("/stub/500")
        public void serverError() {
            throw new RuntimeException("未预期系统崩溃");
        }
    }

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new StubController())
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    @Test
    void shouldReturnRealHttpStatusCodesStrictlyAlignedWithResultCode() throws Exception {
        // 404 BizException
        mockMvc.perform(get("/stub/404"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value(404));

        // 404 NoResourceFoundException
        mockMvc.perform(get("/stub/no-resource"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value(404));

        // 409 BizException & DuplicateKeyException
        mockMvc.perform(get("/stub/409"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value(409));

        mockMvc.perform(get("/stub/dup-key"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value(409));

        // 非标准业务码归一化为 400，确保 HTTP 状态码与 Result.code 完全一致
        mockMvc.perform(get("/stub/custom-code"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value(400));

        // 400 参数缺失 / 类型不匹配 / 非法参数
        mockMvc.perform(get("/stub/require-param"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value(400));

        mockMvc.perform(get("/stub/int-param").param("count", "not-a-number"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value(400));

        mockMvc.perform(get("/stub/illegal-arg"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value(400));

        // 405 Method Not Allowed（含 RFC 9110 Allow 响应头）
        mockMvc.perform(post("/stub/404"))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(header().string("Allow", containsString("GET")))
                .andExpect(jsonPath("$.code").value(405));

        // 415 Unsupported Media Type
        mockMvc.perform(post("/stub/json").contentType(MediaType.TEXT_PLAIN).content("plain-text"))
                .andExpect(status().isUnsupportedMediaType())
                .andExpect(jsonPath("$.code").value(415));

        // 500 Unhandled Server Exception
        mockMvc.perform(get("/stub/500"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.code").value(500));
    }
}

package com.pulsemsg.common;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 全局异常处理器 HTTP 状态码与 Result.code 一致性单元测试。
 */
class GlobalExceptionHandlerTest {

    private MockMvc mockMvc;

    @RestController
    static class StubController {
        @GetMapping("/stub/404")
        public void notFound() {
            throw new BizException(404, "模板不存在");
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
    void shouldReturnRealHttpStatusCodesAlignedWithResultCode() throws Exception {
        mockMvc.perform(get("/stub/404"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value(404));

        mockMvc.perform(get("/stub/409"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value(409));

        mockMvc.perform(get("/stub/custom-code"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value(9999));

        mockMvc.perform(get("/stub/dup-key"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value(409));

        mockMvc.perform(get("/stub/illegal-arg"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value(400));

        mockMvc.perform(get("/stub/500"))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.code").value(500));
    }
}

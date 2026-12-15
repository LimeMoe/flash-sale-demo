package com.example.seckill.exception;

import lombok.Getter;

/**
 * 业务异常。code 会原样传给前端/压测脚本，用来区分"售罄"和"限购"。
 */
@Getter
public class BizException extends RuntimeException {

    private final int code;

    public BizException(String msg) {
        this(4000, msg);
    }

    public BizException(int code, String msg) {
        super(msg);
        this.code = code;
    }
}

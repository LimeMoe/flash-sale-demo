package com.example.seckill.common;

import lombok.Data;

/**
 * 统一返回结构。压测脚本靠 code 判断成功失败，所以 code 必须是数字。
 */
@Data
public class Result<T> {

    /** 0 = 成功，其他都是业务失败 */
    private int code;
    private String msg;
    private T data;

    public static <T> Result<T> ok(T data) {
        Result<T> r = new Result<>();
        r.code = 0;
        r.msg = "ok";
        r.data = data;
        return r;
    }

    public static <T> Result<T> ok() {
        return ok(null);
    }

    public static <T> Result<T> fail(int code, String msg) {
        Result<T> r = new Result<>();
        r.code = code;
        r.msg = msg;
        return r;
    }
}

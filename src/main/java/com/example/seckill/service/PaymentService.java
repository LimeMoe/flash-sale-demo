package com.example.seckill.service;

import com.example.seckill.dao.OrderDao;
import com.example.seckill.entity.SeckillOrder;
import com.example.seckill.exception.BizException;
import com.example.seckill.kafka.OrderEvent;
import com.example.seckill.kafka.OrderEventPublisher;
import com.example.seckill.mq.OrderPayload;
import com.example.seckill.mq.RocketMqProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 支付服务：通过 RocketMQ 事务消息保证订单状态变更与积分通知最终一致，
 * 并异步向 Kafka 广播 PAID 事件供统计消费组处理。
 */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final OrderDao orderDao;
    private final RocketMqProducer producer;
    private final OrderEventPublisher eventPublisher;

    public PaymentService(OrderDao orderDao, RocketMqProducer producer, OrderEventPublisher eventPublisher) {
        this.orderDao = orderDao;
        this.producer = producer;
        this.eventPublisher = eventPublisher;
    }

    public Map<String, Object> pay(String orderNo) {
        SeckillOrder order = orderDao.findByOrderNo(orderNo);
        if (order == null) {
            throw new BizException(4006, "订单不存在：" + orderNo);
        }
        if (order.getStatus() == 1) {
            return result("SUCCESS", orderNo, "订单已支付（幂等返回，不会重复加积分）");
        }
        if (order.getStatus() == 2) {
            throw new BizException(4005, "订单已取消，无法支付");
        }

        // 发事务消息：本地事务（改状态）由 PayTransactionListener 执行
        boolean committed = producer.sendPaidTransaction(
                new OrderPayload(orderNo, order.getUserId(), order.getActivityId()));
        if (!committed) {
            throw new BizException(5002, "支付失败，请稍后重试");
        }

        // 广播统计事件（非强一致辅助链路）
        eventPublisher.publish(new OrderEvent("PAID", orderNo, order.getUserId(), order.getActivityId(),
                order.getAmount() == null ? null : order.getAmount().toPlainString(),
                System.currentTimeMillis()));

        log.info("订单 {} 支付成功，事务消息已提交", orderNo);
        return result("SUCCESS", orderNo, "支付成功，积分稍后到账");
    }

    public SeckillOrder getOrder(String orderNo) {
        return orderDao.findByOrderNo(orderNo);
    }

    private Map<String, Object> result(String status, String orderNo, String msg) {
        Map<String, Object> m = new LinkedHashMap<>();
        String time = LocalDateTime.now().toString();
        m.put("status", status);
        m.put("orderNo", orderNo);
        m.put("msg", msg);
        m.put("time", time);
        return m;
    }
}

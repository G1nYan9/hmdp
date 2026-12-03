package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.springframework.aop.framework.AopContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamReadOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

// Redisson
import org.redisson.api.RedissonClient;

// PostConstruct
import javax.annotation.PostConstruct;

// 事务管理
import org.springframework.transaction.annotation.Transactional;

// Redis Stream
import org.springframework.data.redis.connection.stream.MapRecord;

// Java 集合
import java.util.List;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
@Slf4j
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {


    @Autowired
    private ISeckillVoucherService seckillVoucherService;
    @Autowired
    private RedisIdWorker redisIdWorker;
    @Autowired
    private StringRedisTemplate stringRedisTemplate;
    @Autowired
    private RedissonClient redissonClient;

    private static final DefaultRedisScript<Long>  SECKILL_SCRIPT;
    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);
    }

    private static final ExecutorService SECKILL_ORDER_EXECUTOR = Executors.newSingleThreadExecutor();

    @PostConstruct
    private void init(){
        SECKILL_ORDER_EXECUTOR.submit(new VoucherOrderHandler());
    }

    private IVoucherOrderService proxy;


    private class VoucherOrderHandler implements Runnable {
        String queueName="stream.orders";
        @Override
        public void run() {
            while(true){
                try{
                    //1.获取消息队列中的订单信息
                    List<MapRecord<String,Object,Object>> list =  stringRedisTemplate.opsForStream().read(
                            Consumer.from("g1","c1"),
                            StreamReadOptions.empty().count(1).block(Duration.ofSeconds(2)),
                            StreamOffset.create(queueName, ReadOffset.lastConsumed())
                    );
                    //2.判断消息是否获取成功
                    if(list == null || list.isEmpty()) {
                        //2.1如果获取失败，说明没有消息，继续下一次循环
                        continue;
                    }
                    //2.2如果获取成功，可以下单
                    //解析消息中的订单信息
                    MapRecord<String,Object,Object> record = list.get(0);
                    Map<Object,Object> values = record.getValue();
                    VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values,new VoucherOrder(),true);
                    handleVoucherOrder(voucherOrder);
                    //3.ACK确认
                    stringRedisTemplate.opsForStream().acknowledge(queueName,"g1",record.getId());
                }catch(Exception e){
                    log.error("订单处理异常",e);
                    handlePendingList();
                }
            }
        }

        private void handlePendingList(){
            while(true){
                try{
                    //1.获取pending-list中的订单信息
                    List<MapRecord<String,Object,Object>> list =  stringRedisTemplate.opsForStream().read(
                            Consumer.from("g1","c1"),
                            StreamReadOptions.empty().count(1),
                            StreamOffset.create(queueName, ReadOffset.from("0"))
                    );
                    //2.判断消息是否获取成功
                    if(list == null || list.isEmpty()) {
                        //2.1如果获取失败，说明pending-list没有异常消息，结束循环
                        break;
                    }
                    //2.2如果获取成功，可以下单
                    //解析消息中的订单信息
                    MapRecord<String,Object,Object> record = list.get(0);
                    Map<Object,Object> values = record.getValue();
                    VoucherOrder voucherOrder = BeanUtil.fillBeanWithMap(values,new VoucherOrder(),true);
                    handleVoucherOrder(voucherOrder);
                    //3.ACK确认
                    stringRedisTemplate.opsForStream().acknowledge(queueName,"g1",record.getId());
                }catch(Exception e){
                    log.error("处理pending-list异常",e);
                    try {
                        Thread.sleep(20);
                    } catch (InterruptedException e1) {
                        e1.printStackTrace();
                    }
                }
            }
        }
    }

//    private BlockingQueue<VoucherOrder> orderTasks = new ArrayBlockingQueue<>(1024*1024);
//    private class VoucherOrderHandler implements Runnable {
//        @Override
//        public void run() {
//            while(true){
//                try{
//                    //1.获取队列中的订单信息
//                    VoucherOrder voucherOrder = orderTasks.take();
//                    //2.创建订单
//                    handleVoucherOrder(voucherOrder);
//                }catch(InterruptedException e){
//                   log.error("订单处理异常",e);
//                }
//            }
//
//        }
//    }

    private void handleVoucherOrder(VoucherOrder voucherOrder){
        //1.获取用户id
        Long userId = voucherOrder.getUserId();
        //2.创建锁对象
        RLock lock = redissonClient.getLock("lock:order"+userId);
        //3.尝试获取锁
        boolean isLock=lock.tryLock();
        if(!isLock){
            log.error("不允许重复下单");
            return;
        }
        try{
            proxy.createVoucherOrder(voucherOrder);
        }finally {
             lock.unlock();
        }
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        //获取当前用户id
        Long userId= UserHolder.getUser().getId();
        //获取订单id
        long orderId=redisIdWorker.nextId("order");
        //1.执行lua脚本
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(),String.valueOf(orderId)
        );
        int r=result.intValue();
        //2.判断返回结果是否为0
        if(r != 0) {
            //2.1不为0，没有资格
            return Result.fail(r==1?"库存不足" : "不能重复下单");
        }
//        //2.2为0，有资格，并保存相关信息到阻塞队列
//        VoucherOrder voucherOrder = new VoucherOrder();
//        //设置订单信息
//        voucherOrder.setId(orderId);
//        voucherOrder.setUserId(userId);
//        voucherOrder.setVoucherId(voucherId);
//        //将订单放入阻塞队列
//        orderTasks.add(voucherOrder);
        //3.获取代理对象
        proxy=(IVoucherOrderService) AopContext.currentProxy();

        //4.返回订单id
        return Result.ok(orderId);
    }

//    public Result seckillVoucher(Long voucherId) {
//        //获取当前用户id
//        Long userId= UserHolder.getUser().getId();
//        //1.执行lua脚本
//        Long result = stringRedisTemplate.execute(
//                SECKILL_SCRIPT,
//                Collections.emptyList(),
//                voucherId.toString(),
//                userId.toString()
//        );
//        int r=result.intValue();
//        //2.判断返回结果是否为0
//        if(r != 0) {
//            //2.1不为0，没有资格
//            return Result.fail(r==1?"库存不足" : "不能重复下单");
//        }
//        //2.2为0，有资格，并保存相关信息到阻塞队列
//        VoucherOrder voucherOrder = new VoucherOrder();
//        long orderId=redisIdWorker.nextId("order");
//        //设置订单信息
//        voucherOrder.setId(orderId);
//        voucherOrder.setUserId(userId);
//        voucherOrder.setVoucherId(voucherId);
//        //将订单放入阻塞队列
//        orderTasks.add(voucherOrder);
//        //3.获取代理对象
//        proxy=(IVoucherOrderService) AopContext.currentProxy();
//
//        //4.返回订单id
//        return Result.ok(orderId);
//    }



//    public Result seckillVoucher(Long voucherId) {
//        //1.查询优惠券
//        SeckillVoucher seckillVoucher = seckillVoucherService.getById(voucherId);
//        //2.判断是否处于抢购中
//        //2.1是否开始
//        if(seckillVoucher.getBeginTime().isAfter(LocalDateTime.now())){
//            //未开始
//            return Result.fail("秒杀尚未开始");
//        }
//        //2.2是否结束
//        if(seckillVoucher.getEndTime().isBefore(LocalDateTime.now())){
//            //已结束
//            return Result.fail("秒杀已结束");
//        }
//        //3.库存是否充足
//        if(seckillVoucher.getStock() < 1){
//            //库存不足
//            return Result.fail("库存不足");
//        }
//
//
//        Long userId= UserHolder.getUser().getId();
//        //创建锁对象
//        //SimpleRedisLock lock=new SimpleRedisLock("order:"+userId, stringRedisTemplate);
//        RLock lock=redissonClient.getLock("lock:order:"+userId);
//        //
//        boolean isLock=lock.tryLock();
//        if(!isLock){
//            //获取锁失败
//            return Result.fail("不允许重复下单");
//        }
//        try{
//            //获取代理对象（事务）
//            IVoucherOrderService proxy=(IVoucherOrderService) AopContext.currentProxy();
//            return proxy.createVoucherOrder(voucherId);
//        }finally{
//            //释放锁
//            lock.unlock();
//        }
//
//    }

    @Transactional
    public Result createVoucherOrder(Long voucherId){
        //一人一单
        Long useId= UserHolder.getUser().getId();
        //判断是否已下单
        int count=query().eq("user_id", useId).eq("voucher_id", voucherId).count();
        if(count > 0){
            //已下单
            return Result.fail("用户已下单，不能重复下单");
        }

        //4.扣减库存
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", voucherId)
                //.eq("stock", seckillVoucher.getStock())//乐观锁
                .gt("stock", 0)//优化版乐观锁
                .update();
        if(!success){
            //扣减失败
            return Result.fail("库存不足");
        }

        //5.创建订单
        VoucherOrder voucherOrder = new VoucherOrder();
        //5.1订单id
        long orderId=redisIdWorker.nextId("order");
        voucherOrder.setId(orderId);
        //5.2用户id
        voucherOrder.setUserId(useId);
        //5.3购买的代金券id
        voucherOrder.setVoucherId(voucherId);
        save(voucherOrder);
        //6.返回订单id
        return Result.ok(orderId);
    }


    @Transactional
    public void createVoucherOrder(VoucherOrder voucherOrder){
        //一人一单
        Long useId= voucherOrder.getUserId();
        //判断是否已下单
        int count=query().eq("user_id", useId).eq("voucher_id", voucherOrder.getVoucherId()).count();
        if(count > 0){
            //已下单
            log.error("用户已下单，不能重复下单");
            return;
        }

        //4.扣减库存
        boolean success = seckillVoucherService.update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", voucherOrder.getVoucherId())
                //.eq("stock", seckillVoucher.getStock())//乐观锁
                .gt("stock", 0)//优化版乐观锁
                .update();
        if(!success){
            //扣减失败
            log.error("库存不足");
            return;
        }
        save(voucherOrder);
    }
}

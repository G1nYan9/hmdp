package com.hmdp.utils;

import cn.hutool.core.lang.UUID;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

public class SimpleRedisLock implements ILock {

    private String name;
    private StringRedisTemplate stringRedisTemplate;

    private static final String KEY_PREFIX="lock:";
    private static final String ID_PREFIX= UUID.randomUUID().toString(true)+"-";//进程id
    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT;
    static {
        UNLOCK_SCRIPT = new DefaultRedisScript<>();
        UNLOCK_SCRIPT.setLocation(new ClassPathResource("unlock.lua"));
        UNLOCK_SCRIPT.setResultType(Long.class);
    }

    public SimpleRedisLock(String name, StringRedisTemplate stringRedisTemplate) {
        this.name = name;
        this.stringRedisTemplate = stringRedisTemplate;
    }

    @Override
    public boolean tryLock(long timeoutSec) {
        //包含进程id和线程id的唯一标识
        String threadId =ID_PREFIX+Thread.currentThread().getId();
        //尝试获取锁
        Boolean success= stringRedisTemplate.opsForValue()
                .setIfAbsent(KEY_PREFIX+name,threadId,timeoutSec, TimeUnit.SECONDS);
        return Boolean.TRUE.equals(success);
    }

    @Override
    public void unlock() {
        //  执行lua脚本，释放锁
        stringRedisTemplate.execute(
                UNLOCK_SCRIPT,
                Collections.singletonList(KEY_PREFIX+name),
                ID_PREFIX+Thread.currentThread().getId());
    }

//    @Override
//    public void unlock() {
//        //获取当前线程的唯一标识
//        String threadId =ID_PREFIX+Thread.currentThread().getId();
//        //获取redis中当前存储的锁标识
//        String id=stringRedisTemplate.opsForValue().get(KEY_PREFIX+name);
//        //判断当前线程的唯一标识是否与redis中存储的锁标识一致
//        if(threadId.equals(id)) {
//            //如果一致,则删除锁;不一致则什么都不做，因为不是当前redis中锁不是自己所占有的
//            stringRedisTemplate.delete(KEY_PREFIX + name);
//        }
//    }
}

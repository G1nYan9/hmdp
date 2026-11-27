package com.hmdp.service.impl;

import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONUtil;
import com.hmdp.dto.Result;
import com.hmdp.entity.Shop;
import com.hmdp.entity.ShopType;
import com.hmdp.mapper.ShopTypeMapper;
import com.hmdp.service.IShopTypeService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.stream.Collectors;

import static com.hmdp.utils.RedisConstants.CACHE_SHOP_TYPE_KEY;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Service
public class ShopTypeServiceImpl extends ServiceImpl<ShopTypeMapper, ShopType> implements IShopTypeService {
    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Override
    public Result queryList() {
        String key=CACHE_SHOP_TYPE_KEY;

        //1.从redis查询商铺类型缓存
        List<String> shopTypeJsonList =
                stringRedisTemplate.opsForList().range(key, 0, -1);

        //2.判断是redis中店铺类型是否存在
        List<ShopType> shopTypeList=null;
        if(CollUtil.isNotEmpty(shopTypeJsonList)) {
            //3.存在，直接返回
            shopTypeList=shopTypeJsonList.stream()
                    .map(json->JSONUtil.toBean(json, ShopType.class))
                    .collect(Collectors.toList());
            return Result.ok(shopTypeList);
        }
        //4.不存在，查询数据库
        shopTypeList = query().orderByAsc("sort").list();
        //5.数据库中不存在，返回错误
        if(CollUtil.isEmpty(shopTypeList)) {
            return Result.fail("数据库中不存在店铺类型");
        }
        //6.数据库中存在，写入redis
        List<String> jsonList = shopTypeList.stream()
                .map(JSONUtil::toJsonStr)
                .collect(Collectors.toList());
        stringRedisTemplate.opsForList().leftPushAll(key, jsonList);
        //7.返回
        return Result.ok(shopTypeList);
    }
}

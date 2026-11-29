--1.1优惠券id
local voucherId = ARGV[1]
--1.2用户id
local userId = ARGV[2]
--1.3订单id
local orderId = ARGV[3]


--2.1 库存key
local stockKey = "seckill:stock:" .. voucherId
--2.2 订单key
local orderKey = "seckill:order:" .. voucherId

--3.1判断库存是否充足
if(tonumber(redis.call("get", stockKey)) <= 0) then
    --库存不足,返回1
    return 1
end
--3.2判断用户是否之前已下单，是否具备秒杀资格
if(redis.call("sismember", orderKey, userId) == 1) then
    --用户已下单,返回2
    return 2
end
--3.3用户之前未下单，库存充足，进行秒杀
redis.call("incrby", stockKey, -1)
--3.4用户秒杀成功，将用户id添加到订单key中
redis.call("sadd", orderKey, userId)
--3.5发送消息到队列中
redis.call("xadd", "stream.orders", "*", "userId", userId,"voucherId", voucherId, "id", orderId)
--3.6返回秒杀成功
return 0

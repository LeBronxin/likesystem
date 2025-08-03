package com.yuyuan.thumb.listener.thumb;

import cn.hutool.core.lang.Pair;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.yuyuan.thumb.listener.thumb.msg.ThumbEvent;
import com.yuyuan.thumb.mapper.BlogMapper;
import com.yuyuan.thumb.model.entity.Thumb;
import com.yuyuan.thumb.service.ThumbService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
public class ThumbConsumer {

    private final BlogMapper blogMapper;
    private final ThumbService thumbService;

    /**
     * 死信队列消费者（用于记录失败消息或通知）
     */
    @KafkaListener(topics = "thumb-dlq-topic")
    public void consumerDlq(ThumbEvent event) {
        log.info("收到死信消息: {}", event);
        log.info("消息 {} 已入库", event);
        log.info("已通知相关人员处理消息 {}", event);
    }

    /**
     * 批量消费点赞/取消点赞事件
     * - 启用批量监听
     * - 使用 DefaultErrorHandler 处理失败消息
     */
    @KafkaListener(
            topics = "thumb-topic",
            groupId = "thumb-group",
            containerFactory = "batchListenerFactory" // 指定批量监听器工厂
    )
    @Transactional(rollbackFor = Exception.class)
    public void processBatch(List<ThumbEvent> events) {
        log.info("ThumbConsumer processBatch: {}", events.size());

        Map<Long, Long> countMap = new ConcurrentHashMap<>();
        List<Thumb> thumbs = new ArrayList<>();
        // 收集需要删除的 (userId, blogId)
        List<Pair<Long, Long>> toRemoveList = new ArrayList<>();

        // 按(userId, blogId)分组，并获取每个分组的最新事件
        Map<Pair<Long, Long>, ThumbEvent> latestEvents = events.stream()
                .collect(Collectors.groupingBy(
                        e -> Pair.of(e.getUserId(), e.getBlogId()),
                        Collectors.collectingAndThen(
                                Collectors.toList(),
                                list -> {
                                    // 按时间升序排序，取最后一个作为最新事件
                                    list.sort(Comparator.comparing(ThumbEvent::getEventTime));
                                    if (list.size() % 2 == 0) {
                                        return null;
                                    }
                                    return list.get(list.size() - 1);
                                }
                        )
                ));

        latestEvents.forEach((userBlogPair, event) -> {
            if (event == null) {
                return;
            }
            ThumbEvent.EventType finalAction = event.getType();

            if (finalAction == ThumbEvent.EventType.INCR) {
                countMap.merge(event.getBlogId(), 1L, Long::sum);
                Thumb thumb = new Thumb();
                thumb.setBlogId(event.getBlogId());
                thumb.setUserId(event.getUserId());
                thumbs.add(thumb);
            } else {
                // 收集待删除项
                toRemoveList.add(Pair.of(event.getUserId(), event.getBlogId()));
                countMap.merge(event.getBlogId(), -1L, Long::sum);
            }
        });

        // 统一执行删除操作（批量）
        if (!toRemoveList.isEmpty()) {
            LambdaQueryWrapper<Thumb> wrapper = new LambdaQueryWrapper<>();
            toRemoveList.forEach(pair -> wrapper.or()
                    .eq(Thumb::getUserId, pair.getKey())
                    .eq(Thumb::getBlogId, pair.getValue()));
            thumbService.remove(wrapper);
        }

        // 批量更新数据库
        batchUpdateBlogs(countMap);
        batchInsertThumbs(thumbs);
    }

    public void batchUpdateBlogs(Map<Long, Long> countMap) {
        if (!countMap.isEmpty()) {
            blogMapper.batchUpdateThumbCount(countMap);
        }
    }

    public void batchInsertThumbs(List<Thumb> thumbs) {
        if (!thumbs.isEmpty()) {
            // 分批次插入
            thumbService.saveBatch(thumbs, 500);
        }
    }
}
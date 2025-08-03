-- 创建库
create database if not exists thumb_db;

-- 切换库
use thumb_db;


#DELETE FROM thumb;
-- 用户表
create table if not exists user
(
    id       bigint auto_increment primary key,
    username varchar(128) not null
);
ALTER TABLE user ADD COLUMN password VARCHAR(255) NOT NULL DEFAULT '';

-- 内容表
create table if not exists blog
(
    id         bigint auto_increment primary key,
    userId     bigint                             not null,
    title      varchar(512)                       null comment '标题',
    coverImg   varchar(1024)                      null comment '封面',
    content    text                               not null comment '内容',
    thumbCount int      default 0                 not null comment '点赞数',
    createTime datetime default CURRENT_TIMESTAMP not null comment '创建时间',
    updateTime datetime default CURRENT_TIMESTAMP not null on update CURRENT_TIMESTAMP comment '更新时间'
);
create index idx_userId on blog (userId);

-- 点赞记录表
create table if not exists thumb
(
    id         bigint auto_increment primary key,
    userId     bigint                             not null,
    blogId     bigint                             not null,
    createTime datetime default CURRENT_TIMESTAMP not null comment '创建时间'
);
create unique index idx_userId_blogId on thumb (userId, blogId);

INSERT INTO blog (userId, title, coverImg, content) VALUES
                                                        (1, 'Spring Boot 入门指南', 'https://example.com/covers/spring.jpg', '本文详细介绍 Spring Boot 的核心特性和快速入门方法...'),
                                                        (1, 'MySQL 性能优化实践', 'https://example.com/covers/mysql.jpg', '分享工作中总结的 10 个 MySQL 查询优化技巧...'),
                                                        (2, 'React Hooks 完全解读', 'https://example.com/covers/react.png', '从基础到高级，全面解析 React Hooks 的使用场景...'),
                                                        (3, '微服务架构设计原则', 'https://example.com/covers/microservices.jpg', '如何设计高可用的微服务系统？本文给出 6 个关键原则...'),
                                                        (4, 'Python 数据分析实战', 'https://example.com/covers/python.png', '使用 Pandas 和 Matplotlib 完成电商销售数据分析...'),
                                                        (5, 'Kubernetes 部署最佳实践', 'https://example.com/covers/k8s.png', '生产环境中 K8s 部署应用的 15 个注意事项...'),
                                                        (2, '前端工程化解决方案', 'https://example.com/covers/frontend.jpg', '现代前端项目的构建、测试和部署自动化方案...'),
                                                        (3, 'Go 语言并发模型', 'https://example.com/covers/golang.jpg', '通过实例讲解 Goroutine 和 Channel 的使用模式...'),
                                                        (4, '设计模式实战案例', 'https://example.com/covers/design-patterns.jpg', '20 个真实业务场景下的设计模式应用示例...'),
                                                        (5, 'DevOps 工具链搭建', 'https://example.com/covers/devops.png', '从零开始搭建完整的 CI/CD 流水线教程...');
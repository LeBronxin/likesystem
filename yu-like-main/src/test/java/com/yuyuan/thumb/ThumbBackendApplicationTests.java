package com.yuyuan.thumb;

import cn.hutool.core.util.RandomUtil;
import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.yuyuan.thumb.model.entity.User;
import com.yuyuan.thumb.service.BlogService;
import com.yuyuan.thumb.service.ThumbService;
import com.yuyuan.thumb.service.UserService;
import jakarta.annotation.Resource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import javax.sql.DataSource;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.util.List;

import static org.assertj.core.api.AssertionsForInterfaceTypes.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

@SpringBootTest
@AutoConfigureMockMvc
class ThumbBackendApplicationTests {

    @Resource
    private ThumbService thumbService;

    @Resource
    private UserService userService;

    @Resource
    private BlogService blogService;

    @Resource
    private DataSource dataSource;

    @Resource
    private PasswordEncoder passwordEncoder;

    @Test
    void updateUsersWithSQL() throws SQLException {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {

            // 直接更新所有用户设置默认密码
            // 使用加密后的密码更新所有用户
            String encryptedPassword = passwordEncoder.encode("defaultPassword123");
            String sql = String.format("UPDATE user SET password = '%s' WHERE password = 'defaultPassword123'", encryptedPassword);
            int updated = stmt.executeUpdate(sql);
            System.out.println("更新了 " + updated + " 条用户记录");

        }
    }

    @Test
    void contextLoads() {
        System.out.println(thumbService.list());
        System.out.println(userService.list());
        System.out.println(blogService.list());
    }

    @Test
    void addUser() {
        for (int i = 0; i < 50000; i++) {
            User user = new User();
            user.setUsername(RandomUtil.randomString(6));
            userService.save(user);
        }
    }

    @Resource
    private MockMvc mockMvc;

    @Test
    void testLoginAndExportSessionToCsv() throws Exception {
        List<User> list = userService.list();
        //List<User> list = userService.list(new QueryWrapper<User>().last("LIMIT 1000"));
        try (PrintWriter writer = new PrintWriter(new FileWriter("session_output.csv", true))) {
            // 如果文件是第一次写入，你也可以加一个逻辑写表头
            writer.println("userId,sessionId,timestamp");
            // 分批处理，每批1000个用户
            int batchSize = 1000;
            /*for (User user : list) {
                long testUserId = user.getId();
                String username = user.getUsername();
                // 假设所有用户都使用相同的默认密码
                String password = "defaultPassword123";
                MvcResult result = mockMvc.perform(get("/user/login")
                                .param("username", username)
                                .param("password", password)
                                .contentType(MediaType.APPLICATION_JSON))
                        .andReturn();

                List<String> setCookieHeaders = result.getResponse().getHeaders("Set-Cookie");
                assertThat(setCookieHeaders).isNotEmpty();

                String sessionId = setCookieHeaders.stream()
                        .filter(cookie -> cookie.startsWith("SESSION")) // Spring Session 默认是 SESSION（不是 JSESSIONID）
                        .map(cookie -> cookie.split(";")[0]) // SESSION=xxx
                        .findFirst()
                        .orElseThrow(() -> new RuntimeException("No SESSION found in response"));

                String sessionValue = sessionId.split("=")[1];

                writer.printf("%d,%s,%s%n", testUserId, sessionValue, LocalDateTime.now());

                System.out.println("✅ 写入 CSV：" + testUserId + " -> " + sessionValue);
            }*/
            for (int i = 0; i < list.size(); i += batchSize) {
                int endIndex = Math.min(i + batchSize, list.size());
                List<User> batch = list.subList(i, endIndex);

                // 并行处理每批用户
                batch.parallelStream().forEach(user -> {
                    try {
                        long testUserId = user.getId();
                        String username = user.getUsername();
                        String password = "defaultPassword123";

                        MvcResult result = mockMvc.perform(get("/user/login")
                                        .param("username", username)
                                        .param("password", password)
                                        .contentType(MediaType.APPLICATION_JSON))
                                .andReturn();

                        List<String> setCookieHeaders = result.getResponse().getHeaders("Set-Cookie");

                        if (!setCookieHeaders.isEmpty()) {
                            String sessionId = setCookieHeaders.stream()
                                    .filter(cookie -> cookie.startsWith("SESSION"))
                                    .map(cookie -> cookie.split(";")[0])
                                    .findFirst()
                                    .orElse(null);

                            if (sessionId != null) {
                                String sessionValue = sessionId.split("=")[1];

                                synchronized (writer) {
                                    writer.printf("%d,%s,%s%n", testUserId, sessionValue, LocalDateTime.now());
                                    writer.flush();
                                }

                                System.out.println("✅ 写入 CSV：" + testUserId + " -> " + sessionValue);
                            }
                        }
                    } catch (Exception e) {
                        System.err.println("处理用户 " + user.getId() + " 时出错: " + e.getMessage());
                    }
                });

                System.out.println("完成批次 " + (i/batchSize + 1) + "，共 " + endIndex + " 个用户");
            }
        }
    }


}

package com.yuyuan.thumb.controller;

import cn.hutool.core.util.StrUtil;
import com.yuyuan.thumb.common.BaseResponse;
import com.yuyuan.thumb.common.ResultUtils;
import com.yuyuan.thumb.constant.UserConstant;
import com.yuyuan.thumb.model.entity.User;
import com.yuyuan.thumb.service.UserService;
import jakarta.annotation.Resource;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpSession;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.TimeUnit;

/**
 * @author pine
 */
@RestController
@RequestMapping("user")
public class UserController {

    @Resource
    private UserService userService;

    @Resource
    private RedisTemplate<String, Object> redisTemplate;
    @GetMapping("/login")
    public BaseResponse<User> login(String username, String password, HttpServletRequest request) {
        // 登录失败次数限制
        String failKey = "login:fail:count:" + username;
        String lockKey = "login:fail:lock:" + username;

        if (redisTemplate.hasKey(lockKey)) {
            throw new RuntimeException("账户已锁定，请5分钟后重试");
        }

        Long count = redisTemplate.opsForValue().increment(failKey);
        if (count != null && count > 5) {
            redisTemplate.opsForValue().set(lockKey, "locked", 5, TimeUnit.MINUTES);
            redisTemplate.delete(failKey);
            throw new RuntimeException("尝试次数过多，请5分钟后重试");
        }

        // 校验用户名密码
        User user = userService.checkUser(username, password);
        if (user == null) {
            throw new RuntimeException("用户名或密码错误");
        }

        // 刷新 Session，防止 Session Fixation 攻击
        HttpSession session = request.getSession();
        session.invalidate();
        session = request.getSession(true);
        session.setAttribute(UserConstant.LOGIN_USER, user);

        // 登录成功清除失败记录
        redisTemplate.delete(failKey);

        return ResultUtils.success(user);
    }

    @GetMapping("/get/login")
    public BaseResponse<User> getLoginUser(HttpServletRequest request) {
        User loginUser = (User) request.getSession().getAttribute(UserConstant.LOGIN_USER);
        return ResultUtils.success(loginUser);
    }

    @GetMapping("/register")
    public BaseResponse<String> register(String username, String password) {
        if (StrUtil.isBlank(username) || StrUtil.isBlank(password)) {
            throw new RuntimeException("用户名或密码不能为空");
        }
        userService.registerUser(username, password);
        return ResultUtils.success("注册成功");
    }

    @GetMapping("/logout")
    public BaseResponse<String> logout(HttpServletRequest request) {
        HttpSession session = request.getSession(false);
        if (session != null) {
            session.invalidate(); // 清除 Session
        }
        return ResultUtils.success("已退出登录");
    }

}

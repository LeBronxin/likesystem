package com.yuyuan.thumb.service;

import com.yuyuan.thumb.model.entity.User;
import com.baomidou.mybatisplus.extension.service.IService;
import jakarta.servlet.http.HttpServletRequest;

/**
 * @author pine
 */
public interface UserService extends IService<User> {

    User getLoginUser(HttpServletRequest request);

    User checkUser(String username, String password);

    /**
     * 注册新用户
     *
     * @param username 用户名
     * @param password 密码（明文）
     * @return 返回是否注册成功
     */
    boolean registerUser(String username, String password);


}

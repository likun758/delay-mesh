// Copyright The DelayMesh Authors
// SPDX-License-Identifier: Apache-2.0

package com.delaymesh.api;

import com.delaymesh.api.generated.model.MessageStatus;
import com.delaymesh.api.generated.model.RedeliverRequest;
import com.delaymesh.api.generated.model.ShrinkRequest;
import com.delaymesh.api.generated.model.SubmitMessageRequest;
import com.delaymesh.common.AdminService;
import com.delaymesh.common.MessageService;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Clock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.format.FormatterRegistry;
import org.springframework.http.MediaType;
import org.springframework.http.converter.HttpMessageConverters;
import org.springframework.web.servlet.config.annotation.ContentNegotiationConfigurer;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * The beans of the HTTP API. They need a {@link MessageService}, an {@link AdminService}, {@link
 * ApiAccess} and a {@link Clock}.
 */
@Configuration(proxyBeanMethods = false)
public class ApiConfiguration implements WebMvcConfigurer {
    @Bean
    MessagesController messagesController(MessageService messages) {
        return new MessagesController(messages);
    }

    @Bean
    AdminController adminController(
            AdminService admin,
            MessageService messages,
            Clock clock,
            HttpServletRequest currentRequest) {
        return new AdminController(admin, messages, clock, currentRequest);
    }

    @Bean
    ApiExceptionHandler apiExceptionHandler() {
        return new ApiExceptionHandler();
    }

    @Bean
    ContainerErrorController containerErrorController() {
        return new ContainerErrorController();
    }

    @Bean
    RequestIdFilter requestIdFilter() {
        return new RequestIdFilter();
    }

    @Bean
    AdminCorsFilter adminCorsFilter(ApiAccess access) {
        return new AdminCorsFilter(access);
    }

    @Bean
    TokenFilter tokenFilter(ApiAccess access) {
        return new TokenFilter(access);
    }

    /** Spring would only accept the names of the constants. */
    @Override
    public void addFormatters(FormatterRegistry registry) {
        registry.addConverter(String.class, MessageStatus.class, MessageStatus::fromValue);
    }

    /** Before the converters that would accept everything Jackson accepts. */
    @Override
    public void configureMessageConverters(HttpMessageConverters.ServerBuilder builder) {
        builder.addCustomConverter(
                new BodyReader<>(SubmitMessageRequest.class, 128, SubmitMessageParser::parse));
        builder.addCustomConverter(
                new BodyReader<>(RedeliverRequest.class, 16, AdminRequestParser::parseRedelivery));
        builder.addCustomConverter(
                new BodyReader<>(ShrinkRequest.class, 16, AdminRequestParser::parseShrinking));
    }

    /** Every response is JSON, whatever the caller prefers. */
    @Override
    public void configureContentNegotiation(ContentNegotiationConfigurer configurer) {
        configurer.ignoreAcceptHeader(true).defaultContentType(MediaType.APPLICATION_JSON);
    }
}

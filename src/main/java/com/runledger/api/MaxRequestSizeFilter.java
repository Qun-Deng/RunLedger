package com.runledger.api;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

/**
 * HTTP-level request body cap enforced BEFORE Spring binds {@code @RequestBody byte[]},
 * rejecting oversized Content-Length or chunked bodies (via {@code getInputStream()} or
 * {@code getReader()}) with 413 without unbounded buffering.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class MaxRequestSizeFilter extends OncePerRequestFilter {

    public static final int MAX_REQUEST_BYTES = 10 * 1024 * 1024;

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain) throws ServletException, IOException {
        long contentLength = request.getContentLengthLong();
        if (contentLength > MAX_REQUEST_BYTES) {
            ErrorResponses.write(response, ApiError.payloadTooLarge(
                    "Request body exceeds " + MAX_REQUEST_BYTES + " bytes"));
            return;
        }
        BoundedBodyRequestWrapper wrapped = new BoundedBodyRequestWrapper(request, MAX_REQUEST_BYTES);
        try {
            filterChain.doFilter(wrapped, response);
        } catch (ServletException | IOException | RuntimeException e) {
            if (isBodyTooLarge(e) && !response.isCommitted()) {
                response.reset();
                ErrorResponses.write(response, ApiError.payloadTooLarge(
                        "Request body exceeds " + MAX_REQUEST_BYTES + " bytes"));
                return;
            }
            throw e;
        }
    }

    public static boolean isBodyTooLarge(Throwable t) {
        Throwable curr = t;
        while (curr != null) {
            if (curr instanceof BodyTooLargeException) {
                return true;
            }
            curr = curr.getCause();
        }
        return false;
    }

    public static final class BodyTooLargeException extends IOException {
        BodyTooLargeException(int maxBytes) {
            super("Request body exceeds " + maxBytes + " bytes");
        }
    }

    private static final class BoundedBodyRequestWrapper extends HttpServletRequestWrapper {
        private final int maxBytes;
        private ServletInputStream cachedStream;
        private BufferedReader cachedReader;

        BoundedBodyRequestWrapper(HttpServletRequest request, int maxBytes) {
            super(request);
            this.maxBytes = maxBytes;
        }

        @Override
        public ServletInputStream getInputStream() throws IOException {
            if (cachedStream == null) {
                ServletInputStream delegate = super.getInputStream();
                cachedStream = new ServletInputStream() {
                    private long readCount = 0;

                    @Override
                    public int read() throws IOException {
                        int b = delegate.read();
                        if (b != -1 && ++readCount > maxBytes) {
                            throw new BodyTooLargeException(maxBytes);
                        }
                        return b;
                    }

                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        int n = delegate.read(b, off, len);
                        if (n > 0) {
                            readCount += n;
                            if (readCount > maxBytes) {
                                throw new BodyTooLargeException(maxBytes);
                            }
                        }
                        return n;
                    }

                    @Override
                    public boolean isFinished() {
                        return delegate.isFinished();
                    }

                    @Override
                    public boolean isReady() {
                        return delegate.isReady();
                    }

                    @Override
                    public void setReadListener(ReadListener readListener) {
                        delegate.setReadListener(readListener);
                    }
                };
            }
            return cachedStream;
        }

        @Override
        public BufferedReader getReader() throws IOException {
            if (cachedReader == null) {
                String enc = getCharacterEncoding();
                java.nio.charset.Charset cs = enc == null ? StandardCharsets.UTF_8 : java.nio.charset.Charset.forName(enc);
                cachedReader = new BufferedReader(new InputStreamReader(getInputStream(), cs));
            }
            return cachedReader;
        }
    }
}

package com.boletopay.api;

import com.boletopay.boleto.InvalidBoletoException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class ApiExceptionHandler {

    @ExceptionHandler(InvalidBoletoException.class)
    ProblemDetail invalidBoleto(InvalidBoletoException e) {
        return problem(HttpStatus.UNPROCESSABLE_ENTITY, "Invalid boleto", e.reason().name());
    }

    @ExceptionHandler(ApiException.class)
    ProblemDetail api(ApiException e) {
        return problem(e.status(), e.error().name(), e.error().name());
    }

    @ExceptionHandler(MissingServletRequestParameterException.class)
    ProblemDetail missingParameter(MissingServletRequestParameterException e) {
        return problem(HttpStatus.BAD_REQUEST, "Missing request parameter: " + e.getParameterName(),
                ApiError.MISSING_PARAMETER.name());
    }

    @ExceptionHandler(MissingRequestHeaderException.class)
    ProblemDetail missingHeader(MissingRequestHeaderException e) {
        return problem(HttpStatus.BAD_REQUEST, "Missing request header: " + e.getHeaderName(), ApiError.MISSING_HEADER.name());
    }

    @ExceptionHandler({MethodArgumentNotValidException.class, HttpMessageNotReadableException.class})
    ProblemDetail invalidBody(Exception e) {
        return problem(HttpStatus.BAD_REQUEST, "Invalid request body", ApiError.INVALID_REQUEST_BODY.name());
    }

    private static ProblemDetail problem(HttpStatus status, String detail, String reason) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(status, detail);
        pd.setTitle(status.getReasonPhrase());
        pd.setProperty("reason", reason);
        return pd;
    }
}

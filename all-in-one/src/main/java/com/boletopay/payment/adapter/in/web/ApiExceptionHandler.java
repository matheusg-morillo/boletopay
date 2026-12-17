package com.boletopay.payment.adapter.in.web;

import com.boletopay.payment.application.port.in.BalanceUnavailableException;
import com.boletopay.payment.application.port.in.PaymentRejectedException;
import com.boletopay.payment.domain.boleto.InvalidBoletoException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.TypeMismatchException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.ErrorResponse;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class ApiExceptionHandler {

  private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

  @ExceptionHandler(InvalidBoletoException.class)
  ProblemDetail invalidBoleto(InvalidBoletoException e) {
    return problem(HttpStatus.UNPROCESSABLE_ENTITY, "Invalid boleto", e.reason().name());
  }

  @ExceptionHandler(PaymentRejectedException.class)
  ProblemDetail rejected(PaymentRejectedException e) {
    ApiError error = switch (e.reason()) {
      case IDEMPOTENCY_KEY_REUSED -> ApiError.IDEMPOTENCY_KEY_REUSED;
      case AMOUNT_NOT_MONETARY -> ApiError.AMOUNT_NOT_MONETARY;
      case ZERO_AMOUNT -> ApiError.ZERO_AMOUNT;
      case UNKNOWN_ACCOUNT -> ApiError.UNKNOWN_ACCOUNT;
      case WORKFLOW_NOT_FOUND -> ApiError.WORKFLOW_NOT_FOUND;
    };
    HttpStatus status = switch (e.reason()) {
      case IDEMPOTENCY_KEY_REUSED -> HttpStatus.CONFLICT;
      case AMOUNT_NOT_MONETARY, ZERO_AMOUNT, UNKNOWN_ACCOUNT -> HttpStatus.UNPROCESSABLE_ENTITY;
      case WORKFLOW_NOT_FOUND -> HttpStatus.NOT_FOUND;
    };
    return api(new ApiException(status, error));
  }

  @ExceptionHandler(BalanceUnavailableException.class)
  ProblemDetail balanceUnavailable(BalanceUnavailableException e) {
    log.warn("Balance unavailable: {}", e.getMessage());
    return api(new ApiException(HttpStatus.SERVICE_UNAVAILABLE, ApiError.BALANCE_UNAVAILABLE));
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
    return problem(HttpStatus.BAD_REQUEST, "Missing request header: " + e.getHeaderName(),
        ApiError.MISSING_HEADER.name());
  }

  @ExceptionHandler({ MethodArgumentNotValidException.class, HttpMessageNotReadableException.class })
  ProblemDetail invalidBody(Exception e) {
    return problem(HttpStatus.BAD_REQUEST, "Invalid request body", ApiError.INVALID_REQUEST_BODY.name());
  }

  /**
   * Everything not mapped above. Framework errors keep their HTTP status (and
   * headers such as {@code Allow});
   * anything else is a 500. The body never carries the exception message or a
   * stack trace.
   */
  @ExceptionHandler(Exception.class)
  ResponseEntity<ProblemDetail> fallback(Exception e) {
    HttpStatus status;
    HttpHeaders headers = new HttpHeaders();
    if (e instanceof ErrorResponse er) {
      status = HttpStatus.resolve(er.getStatusCode().value());
      headers.addAll(er.getHeaders());
    } else if (e instanceof TypeMismatchException) {
      status = HttpStatus.BAD_REQUEST;
    } else {
      status = null;
    }
    if (status == null || status.is5xxServerError()) {
      log.error("Unhandled exception, answering 500", e);
      status = status == null ? HttpStatus.INTERNAL_SERVER_ERROR : status;
    }
    ApiError reason = reasonFor(status);
    return ResponseEntity.status(status).headers(headers)
        .contentType(MediaType.APPLICATION_PROBLEM_JSON)
        .body(problem(status, status.getReasonPhrase(), reason.name()));
  }

  private static ApiError reasonFor(HttpStatus status) {
    return switch (status) {
      case NOT_FOUND -> ApiError.NOT_FOUND;
      case METHOD_NOT_ALLOWED -> ApiError.METHOD_NOT_ALLOWED;
      case NOT_ACCEPTABLE -> ApiError.NOT_ACCEPTABLE;
      case UNSUPPORTED_MEDIA_TYPE -> ApiError.UNSUPPORTED_MEDIA_TYPE;
      default -> status.is4xxClientError() ? ApiError.INVALID_REQUEST : ApiError.INTERNAL_ERROR;
    };
  }

  private static ProblemDetail problem(HttpStatus status, String detail, String reason) {
    ProblemDetail pd = ProblemDetail.forStatusAndDetail(status, detail);
    pd.setTitle(status.getReasonPhrase());
    pd.setProperty("reason", reason);
    return pd;
  }
}

-- A declined ReserveBalance is recorded, so a redelivered duplicate repeats the decline instead of
-- debiting a balance that rose in the meantime.
ALTER TABLE reservation DROP CONSTRAINT reservation_status_check;
ALTER TABLE reservation ADD CONSTRAINT reservation_status_check
  CHECK (status IN ('HELD', 'CAPTURED', 'RELEASED', 'DECLINED'));

export function withTimeout<T>(
  p: Promise<T>,
  ms: number,
  label = "AMQP operation",
): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;

  const timeout = new Promise<T>((_, reject) => {
    timer = setTimeout(() => {
      reject(new Error(`${label} timed out after ${ms} ms`));
    }, ms);
  });

  return Promise.race([p, timeout]).finally(() => {
    if (timer) {
      clearTimeout(timer);
    }
  });
}

export async function request(path, method = 'GET', body) {
  const options = {method};
  if (body !== undefined) {
    options.headers = {'Content-Type': 'application/json'};
    options.body = JSON.stringify(body);
  }
  let response;
  try {
    response = await fetch(path, options);
  } catch {
    throw new Error('连接中断，请核对当前卷状态');
  }
  const data = await response.json().catch(() => null);
  if (!response.ok || data === null) {
    const error = new Error(data?.message ?? `服务响应 ${response.status}`);
    error.status = response.status;
    if (data && typeof data === 'object') Object.assign(error, data);
    throw error;
  }
  return data;
}

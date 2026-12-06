/** The browser uses one origin; Next.js forwards API and SSE requests to Fastify. */
const apiOrigin = process.env.DURABLEFLOW_API_ORIGIN || 'http://127.0.0.1:4000';

export default {
  async rewrites() {
    return [{ source: '/api/v1/:path*', destination: `${apiOrigin}/api/v1/:path*` }];
  },
};

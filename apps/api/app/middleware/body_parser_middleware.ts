import BodyParser from '@adonisjs/core/bodyparser_middleware'
import type { HttpContext } from '@adonisjs/core/http'
import type { NextFn } from '@adonisjs/core/types/http'
import config from '#config/bodyparser'

const defaultParser = new BodyParser(config)
const turnParser = new BodyParser({ ...config, json: { ...config.json, limit: '8mb' } })

function isTurnRoute(ctx: HttpContext) {
  return ctx.route?.name === 'ingest.turns.store' || ctx.route?.name === 'ingest.turns.storeBatch'
}

export default class BodyParserMiddleware {
  handle(ctx: HttpContext, next: NextFn) {
    // Defer large JSON bodies until the device key has been authenticated.
    return isTurnRoute(ctx) ? next() : defaultParser.handle(ctx, next)
  }
}

export function parseTurnBody(ctx: HttpContext, next: NextFn) {
  return isTurnRoute(ctx) ? turnParser.handle(ctx, next) : next()
}

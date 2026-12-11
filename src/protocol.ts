import { EventsService } from './gen/sdk/events/v1/events_pb.js'
import { ProfilesSDKService } from './gen/sdk/profiles/v1/profiles_pb.js'
import { ActivityService } from './gen/shared/activity/v1/activity_pb.js'
import { InsightsService } from './gen/shared/insights/v1/insights_pb.js'
import { ProfilesService } from './gen/shared/profiles/v1/profiles_pb.js'

/** This repository's name, which CheckCompatibility gets as `sdk`. */
export const SDK_NAME = 'sdk-node'

// The protocol package behind each kind of call, read from the generated service descriptors so a
// renamed package can't leave a hand-typed name behind. REQUIRES names the same five.
export const PKG_EVENTS = EventsService.file.proto.package
export const PKG_IDENTIFY = ProfilesSDKService.file.proto.package
export const PKG_PROFILES = ProfilesService.file.proto.package
export const PKG_ACTIVITY = ActivityService.file.proto.package
export const PKG_INSIGHTS = InsightsService.file.proto.package

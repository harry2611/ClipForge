import { useSyncExternalStore } from 'react'
import { authStore } from './api'

export const useAuth = () => useSyncExternalStore(authStore.subscribe, authStore.get)

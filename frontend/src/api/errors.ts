import axios from 'axios'

export function apiStatus(error: unknown): number | undefined {
  return axios.isAxiosError(error)
    ? error.response?.status
    : undefined
}

export function apiErrorMessage(error: unknown): string {
  switch (apiStatus(error)) {
    case 400:
      return 'Check the information entered and try again.'
    case 401:
      return 'Invalid credentials or expired session.'
    case 403:
      return 'You do not have permission to perform this action.'
    case 404:
      return 'The requested resource was not found.'
    case 409:
      return 'The request conflicts with an existing record.'
    case 429:
      return 'Too many attempts. Please try again later.'
    case 500:
    case 502:
    case 503:
    case 504:
      return 'TaskMesh is temporarily unavailable.'
    default:
      return 'Unable to complete the request. Check your connection and try again.'
  }
}

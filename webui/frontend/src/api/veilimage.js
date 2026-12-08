import http from './request'

export const getVeilImageStatus = () => http.get('/api/veilimage/status')
export const saveVeilImageConfig = (payload) => http.post('/api/veilimage/config', payload)
export const addVeilImageCdks = (keys, note = '') => http.post('/api/veilimage/cdks', { keys, note })
export const enableVeilImageCdk = (id) => http.post(`/api/veilimage/cdks/${id}/enable`)
export const pauseVeilImageCdk = (id) => http.post(`/api/veilimage/cdks/${id}/pause`)
export const resetVeilImageCdk = (id) => http.post(`/api/veilimage/cdks/${id}/reset`)
export const deleteVeilImageCdk = (id) => http.delete(`/api/veilimage/cdks/${id}`)
export const claimVeilImageNow = (payload = {}) => http.post('/api/veilimage/claim', payload)

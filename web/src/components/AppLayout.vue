<script setup lang="ts">
import { computed, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useAuthStore } from '../stores/auth'

const route = useRoute()
const router = useRouter()
const auth = useAuthStore()

const navItems = [
  { path: '/trend', label: 'Market Trend', short: '股票', title: '股票趋势' },
  { path: '/trend/crypto', label: 'Crypto Trend', short: '加密', title: '加密趋势' },
  { path: '/macro', label: '宏观与大宗', short: '宏观', title: '宏观与大宗' },
  { path: '/list', label: '自选', short: '自选', title: '自选列表' },
  { path: '/holds', label: '持仓', short: '持仓', title: '持仓与交易' },
]

const pageTitle = computed(() => navItems.find(n => n.path === route.path)?.title || '')
watch(pageTitle, title => {
  document.title = title ? title + ' · Trade DB' : 'Trade DB'
}, { immediate: true })

function handleLogout() {
  auth.logout()
  document.title = 'Trade DB'
  router.push('/login')
}
</script>

<template>
  <div class="layout">
    <header class="masthead">
      <div class="masthead-inner">
        <router-link class="brand" to="/trend" aria-label="Trade DB 股票趋势">
          <svg width="30" height="30" viewBox="0 0 32 32" fill="none" aria-hidden="true">
            <rect width="32" height="32" rx="8" fill="currentColor" />
            <path d="M7 22V17H11V25H7V22ZM14 25V12H18V25ZM21 25V7H25V25Z" fill="#FAFCF4"/>
            <path d="M7 7H18L7 14Z" fill="#A6D6A5"/>
          </svg>
          <span>Trade DB</span>
        </router-link>
        <nav class="main-nav" aria-label="市场与账户">
          <router-link
            v-for="item in navItems" :key="item.path" :to="item.path"
            class="nav-link" :class="{ active: route.path === item.path }"
            :aria-label="item.title"
          >
            <span class="wide">{{ item.label }}</span>
            <span class="short">{{ item.short }}</span>
          </router-link>
        </nav>
        <div class="account">
          <span class="user-name" :title="auth.username">{{ auth.username }}</span>
          <button type="button" @click="handleLogout">
            <svg width="16" height="16" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
              <path d="M8 3H3V17H8M8 10H17M13.5 6.5L17 10L13.5 13.5"/>
            </svg>退出
          </button>
        </div>
      </div>
    </header>
    <main class="content-area" :class="{ portfolio: route.path === '/list' || route.path === '/holds' }">
      <h1 v-if="route.path === '/list' || route.path === '/holds'">{{ pageTitle }}</h1>
      <slot />
    </main>
  </div>
</template>

<style scoped>
.layout {
  --gutter: clamp(16px, 3vw, 52px);
  min-height: 100vh;
}
.masthead { background: white; border-bottom: 1px solid var(--border); }
.masthead-inner, .content-area {
  width: 100%;
  max-width: calc(1680px + 2 * var(--gutter));
  margin-inline: auto;
  padding-inline: var(--gutter);
}
.masthead-inner, .main-nav, .brand, .nav-link, .account, .account button { display: flex; align-items: center; }
.masthead-inner { gap: clamp(20px, 4vw, 70px); min-height: 62px; }
.brand { color: var(--accent); gap: 10px; white-space: nowrap; }
.brand span { font-size: 18px; font-weight: 710; letter-spacing: -.65px; color: var(--text); }
.main-nav { align-self: stretch; gap: clamp(18px, 2.25vw, 38px); }
.nav-link { height: 100%; position: relative; color: var(--text-secondary); font-weight: 500; white-space: nowrap; }
.nav-link:hover { color: var(--accent); }
.nav-link.active { color: var(--accent); font-weight: 650; }
.nav-link.active::after { position: absolute; content: ''; inset: auto 0 -1px; height: 3px; background: var(--accent); border-radius: 3px 3px 0 0; }
.short { display: none; }
.account { margin-left: auto; color: var(--text-secondary); font-size: 13px; gap: 14px; min-width: 0; }
.user-name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; max-width: 160px; }
.account button { color: inherit; font-size: 13px; gap: 5px; white-space: nowrap; padding-block: 10px; }
.account button:hover { color: var(--red); }
.content-area { padding-block: 24px 64px; }
.content-area.portfolio { max-width: calc(1280px + 2 * var(--gutter)); }
.content-area h1 { font-size: 24px; letter-spacing: -.4px; margin: 0 0 18px; }
@media (max-width: 920px) {
  .wide { display: none; }
  .short { display: inline; }
  .main-nav { gap: 26px; }
}
@media (max-width: 680px) {
  .masthead-inner { flex-wrap: wrap; gap: 0 16px; padding-top: 4px; }
  .brand { gap: 7px; }
  .brand span { font-size: 16px; }
  .brand svg { width: 25px; height: 25px; }
  .account { min-height: 40px; gap: 10px; }
  .user-name { max-width: 25vw; }
  .main-nav { order: 3; width: 100%; gap: 0; }
  .nav-link { flex: 1; justify-content: center; height: 42px; }
  .nav-link.active::after { inset-inline: 15%; }
  .content-area { padding-block: 16px 48px; }
  .content-area h1 { font-size: 21px; margin-bottom: 12px; }
}
</style>
